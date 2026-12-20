"""The single-machine alternative: the events part of a full rebuild in DuckDB.

    python /home/jovyan/work/measurement/single_machine_events.py <dataset>[+<dataset>...]

Measured with measure_spark.sh and KK_RUNNER=duckdb, inside the spark
container with its limits unchanged (4 CPUs, 6 GB), so both engines get the
same hardware. It needs DuckDB, pinned, installed once into the lake volume
(not into the image, which stays as provided):

    pip install --target /home/jovyan/lake/tools/duckdb-1.5.6 duckdb==1.5.6

It does the work that takes about 76% of a Spark full rebuild
(runtime_report.md): read both clickstream platforms, apply the same rules as
jobs/events.py (event-type mapping, price units, anonymous shoppers, the
catalogue join, the rejection reasons and the first-delivery rule for repeated
copies), write curated events and quarantine rows, count the hourly shopper
measures, and reconcile. Stop rules raise an error, as in Spark.

Several datasets joined by "+" are read as one input, for a volume the
generator cannot produce (it stops at twice today's): history+scale_2_0 is
three times today's events. Each event id is then prefixed with its
dataset's position (one digit), so every row stays distinct, as in one history
of that size; the datasets must share one catalogue, which is checked. The
prefix is one character because DuckDB keeps strings of up to 12 bytes inline
and the ids are 8 to 10: a longer prefix moved every id to the heap and ran
out of memory before the first step (duckdb_triple_run1 to 3, 16 December).

It writes plain Parquet under /home/jovyan/lake/single_machine/<dataset>/, an
experiment, never what Adwoa queries. checks/single_machine_agreement.py
compares the result with the curated Iceberg tables.
"""

import filecmp
import sys
import time
from collections.abc import Callable
from pathlib import Path

import duckdb

DATA_ROOT = Path("/home/jovyan/data")
OUT_ROOT = Path("/home/jovyan/lake/single_machine")
MEMORY_LIMIT = "4GB"  # the 6 GB container also holds DuckDB's own overhead and Jupyter
THREADS = 4  # the container's CPUs
StepDone = Callable[[str], None]  # records one step's time (step_logger)

# jobs/events.py EVENT_TYPES, as "platform:source name" -> curated name.
EVENT_TYPES = {
    "old:page_view": "view",
    "old:cart_add": "add_to_cart",
    "old:search": "search",
    "old:wishlist": "wishlist",
    "old:purchase": "purchase",
    "new:view": "view",
    "new:add_to_cart": "add_to_cart",
    "new:search": "search",
    "new:wishlist": "wishlist",
    "new:purchase": "purchase",
}
SHOPPER_MEASURES = {"views": "view", "cart_adds": "add_to_cart", "purchases": "purchase"}
CURATED_COLUMNS = [
    "event_id",
    "event_ts",
    "event_type",
    "source_event_type",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "price_ghs",
    "device",
    "city",
    "referrer",
    "order_id",
    "app_version",
    "platform",
    "arrival_month",
    "arrival_day",
    "source_file",
]
COMPARED_COLUMNS = [
    column for column in CURATED_COLUMNS if column not in {"arrival_month", "arrival_day", "source_file"}
]
RAW_COLUMNS = [
    "platform",
    "event_id",
    "session_id",
    "source_customer_id",
    "product_id",
    "source_event_type",
    "event_ts",
    "source_price",
    "device",
    "city",
    "referrer",
    "order_id",
    "app_version",
    "arrival_month",
    "arrival_day",
]


def step_logger() -> StepDone:
    """Same step log as jobs/pipeline_run.Stage, so the harness records step times."""
    import os

    log = os.environ.get("KK_STEP_LOG")
    started = time.time()

    def done(name: str) -> None:
        nonlocal started
        now = time.time()
        print(f"  {name}: {now - started:,.0f} s", flush=True)
        if log:
            with open(log, "a", encoding="utf-8") as out:
                out.write(f"{name}\t{started:.3f}\t{now:.3f}\n")
        started = now

    return done


def raw_events_sql(raw: Path, id_prefix: str) -> str:
    """Both clickstream platforms of one dataset; ids prefixed when datasets are combined."""
    event_id = f"'{id_prefix}' || event_id" if id_prefix else "event_id"
    return f"""
        SELECT 'old' AS platform, {event_id} AS event_id, session_id, product_id::INTEGER AS product_id,
               device, city, referrer, order_id,
               event_type AS source_event_type,
               event_ts::TIMESTAMP AS event_ts,                 -- wall clock, read as UTC
               customer_id::BIGINT AS source_customer_id,
               price_ghs::DOUBLE AS source_price,
               round(price_ghs, 2)::DECIMAL(12, 2) AS price_ghs,
               NULL::VARCHAR AS app_version,
               make_date(year, month, 1) AS arrival_month,
               NULL::DATE AS arrival_day,
               'file:' || filename AS source_file
        FROM read_parquet('{raw}/clickstream/year=*/month=*/*.parquet', hive_partitioning = true,
                          hive_types = {{'year': INTEGER, 'month': INTEGER}},
                          union_by_name = true, filename = true)
        UNION ALL BY NAME
        SELECT 'new' AS platform, {event_id} AS event_id, session_id, product_id::INTEGER AS product_id,
               device, city, referrer, order_id,
               event_type AS source_event_type,
               event_ts::TIMESTAMP AS event_ts,                 -- an instant, UTC session
               customer_id::BIGINT AS source_customer_id,
               price_pesewas::DOUBLE AS source_price,
               (price_pesewas::DECIMAL(14, 0) / 100)::DECIMAL(12, 2) AS price_ghs,
               app_version,
               date_trunc('month', ingest_date)::DATE AS arrival_month,
               ingest_date AS arrival_day,
               'file:' || filename AS source_file
        FROM read_parquet('{raw}/clickstream/ingest_date=*/*.parquet', hive_partitioning = true,
                          hive_types = {{'ingest_date': DATE}},
                          union_by_name = true, filename = true)
    """


def output_folder(dataset: str, datasets: list[str]) -> Path:
    """Check the datasets share one catalogue, and empty the experiment's own output folder."""
    raw = DATA_ROOT / datasets[0]  # the catalogue, the same file in every dataset
    catalogue = "reference/products.parquet"
    same = (filecmp.cmp(raw / catalogue, DATA_ROOT / name / catalogue, shallow=False) for name in datasets)
    if not all(same):
        raise SystemExit(f"the datasets do not share one catalogue: {dataset}")
    out = OUT_ROOT / dataset
    if out.exists():
        import shutil

        shutil.rmtree(out)  # an experiment's own output, rewritten on every run
    out.mkdir(parents=True)
    return out


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{MEMORY_LIMIT}'")
    con.execute(f"SET threads = {THREADS}")
    con.execute(f"SET temp_directory = '{OUT_ROOT / 'spill'}'")
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET preserve_insertion_order = false")
    return con


def create_checked_view(con: duckdb.DuckDBPyConnection, datasets: list[str]) -> None:
    """raw_events: every dataset's events; checked: typed, with each row's rejection reason."""
    raw = DATA_ROOT / datasets[0]  # the catalogue, the same file in every dataset
    mapping = ", ".join(
        f"'{source_type}': '{curated_type}'" for source_type, curated_type in EVENT_TYPES.items()
    )
    combined = len(datasets) > 1
    raw_events = "\n        UNION ALL BY NAME\n".join(
        raw_events_sql(DATA_ROOT / name, str(position) if combined else "")
        for position, name in enumerate(datasets)
    )
    con.execute(f"CREATE VIEW raw_events AS {raw_events}")
    con.execute(f"""
        CREATE VIEW checked AS
        WITH typed AS (
            SELECT raw_event.*,
                   CASE WHEN source_event_type IS NOT NULL
                             AND MAP {{{mapping}}}[platform || ':' || source_event_type] IS NULL
                        THEN error('event type outside the known list (F-01): '
                                   || platform || ' ' || source_event_type)
                        ELSE MAP {{{mapping}}}[platform || ':' || source_event_type] END AS event_type,
                   CASE WHEN source_customer_id < 0
                        THEN error('negative customer_id (F-07) on event ' || event_id)
                        WHEN source_customer_id != 0 THEN source_customer_id END AS customer_id,
                   product.category
            FROM raw_events raw_event
            LEFT JOIN read_parquet('{raw}/reference/products.parquet') product
                   ON raw_event.product_id = product.product_id::INTEGER
        )
        SELECT *,
               coalesce(date_trunc('month', event_ts)::DATE, arrival_month) AS row_month,
               CASE WHEN event_id IS NULL THEN 'missing event_id'
                    WHEN event_ts IS NULL THEN 'missing event time'
                    WHEN session_id IS NULL THEN 'missing session_id'
                    WHEN source_event_type IS NULL THEN 'missing event type'
                    WHEN event_type = 'search' AND (product_id IS NOT NULL OR price_ghs IS NOT NULL)
                        THEN 'search with a product or price'
                    WHEN event_type != 'search' AND (product_id IS NULL OR price_ghs IS NULL)
                        THEN 'product event without a product or price'
                    WHEN price_ghs < 0 THEN 'negative price'
                    WHEN product_id IS NOT NULL AND category IS NULL
                        THEN 'product not in the catalogue'
               END AS reject_reason
        FROM typed
    """)


def rank_repeats(con: duckdb.DuckDBPyConnection, done: StepDone) -> None:
    # ADR-002: only ids delivered more than once are ranked.
    con.execute("""
        CREATE TEMP TABLE repeated AS
        SELECT event_id FROM checked WHERE reject_reason IS NULL
        GROUP BY event_id HAVING count(*) > 1
    """)
    hashed = ", ".join(COMPARED_COLUMNS)
    con.execute(f"""
        CREATE TEMP TABLE ranked AS
        SELECT *,
               row_number() OVER (PARTITION BY event_id ORDER BY arrival_month,
                                  arrival_day NULLS FIRST, source_file) AS copy_rank,
               min(hash({hashed})) OVER (PARTITION BY event_id)
                 != max(hash({hashed})) OVER (PARTITION BY event_id) AS copies_differ
        FROM checked
        WHERE reject_reason IS NULL AND event_id IN (SELECT event_id FROM repeated)
    """)
    differ = con.execute("SELECT any_value(event_id) FROM ranked WHERE copies_differ").fetchone()[0]
    if differ is not None:
        raise SystemExit(f"STOPPED: copies differ beyond their arrival (ADR-002): event {differ}")
    done("repeated deliveries ranked")


def write_events(con: duckdb.DuckDBPyConnection, out: Path, done: StepDone) -> None:
    columns = ", ".join(CURATED_COLUMNS)
    con.execute(f"""
        COPY (
            SELECT {columns}, strftime(event_ts, '%Y-%m') AS event_month FROM checked
            WHERE reject_reason IS NULL AND event_id NOT IN (SELECT event_id FROM repeated)
            UNION ALL
            SELECT {columns}, strftime(event_ts, '%Y-%m') AS event_month FROM ranked
            WHERE copy_rank = 1
        ) TO '{out}/events' (FORMAT parquet, PARTITION_BY (event_month), COMPRESSION zstd)
    """)
    done("curated events written")


def shopper_kinds() -> str:
    return ", ".join(f"'{kind}'" for kind in SHOPPER_MEASURES.values())


def write_hourly_counts(con: duckdb.DuckDBPyConnection, out: Path, done: StepDone) -> None:
    sums = ", ".join(
        f"sum((event_type = '{kind}')::BIGINT) AS {name}" for name, kind in SHOPPER_MEASURES.items()
    )
    kinds = shopper_kinds()
    con.execute(f"""
        COPY (
            SELECT scope, date_trunc('hour', event_ts) AS hour, {sums}
            FROM (SELECT event_type, event_ts, unnest([category, 'ALL']) AS scope
                  FROM read_parquet('{out}/events/*/*.parquet')
                  WHERE event_type IN ({kinds}))
            WHERE scope IS NOT NULL
            GROUP BY ALL
        ) TO '{out}/hourly_shopper_counts.parquet' (FORMAT parquet, COMPRESSION zstd)
    """)
    done("hourly shopper counts written")


def write_quarantine(con: duckdb.DuckDBPyConnection, out: Path, done: StepDone) -> None:
    raw_struct = ", ".join(f"'{column}': {column}" for column in RAW_COLUMNS)
    con.execute(f"""
        COPY (
            SELECT 'events' AS source, row_month, reject_reason AS reason, event_id AS row_key,
                   source_file, to_json({{{raw_struct}}}) AS raw_row
            FROM checked WHERE reject_reason IS NOT NULL
            UNION ALL
            SELECT 'events', row_month, 'repeated delivery', event_id, source_file,
                   to_json({{{raw_struct}}})
            FROM ranked WHERE copy_rank > 1
        ) TO '{out}/quarantine.parquet' (FORMAT parquet, COMPRESSION zstd)
    """)
    done("quarantine written")


def reconcile(con: duckdb.DuckDBPyConnection, out: Path, done: StepDone) -> None:
    """Print the row balance; exit 2 if any row is unexplained or the hourly counts disagree."""
    kinds = shopper_kinds()
    read = con.execute("SELECT count(*) FROM raw_events").fetchone()[0]
    curated = con.execute(f"SELECT count(*) FROM read_parquet('{out}/events/*/*.parquet')").fetchone()[0]
    reasons = con.execute(f"""SELECT reason, count(*) FROM read_parquet('{out}/quarantine.parquet')
                              GROUP BY reason ORDER BY reason""").fetchall()
    shopper = con.execute(f"""SELECT count(*) FROM read_parquet('{out}/events/*/*.parquet')
                              WHERE event_type IN ({kinds})""").fetchone()[0]
    counted = con.execute(f"""SELECT count(*), sum(views + cart_adds + purchases)::BIGINT
                              FROM read_parquet('{out}/hourly_shopper_counts.parquet')
                              WHERE scope = 'ALL'""").fetchone()
    unexplained = read - curated - sum(count for _, count in reasons)
    print(f"rows read: {read:,}")
    print(f"curated: {curated:,}")
    for reason, count in reasons:
        print(f"quarantined: {reason}: {count:,}")
    print(f"unexplained: {unexplained:,}")
    print(f"curated views, cart adds and purchases: {shopper:,}")
    print(f"hours with any of them: {counted[0]:,}")
    print(f"events the hourly counts do not add up to: {shopper - (counted[1] or 0):,}")
    done("reconciled")
    if unexplained or shopper != counted[1]:
        raise SystemExit(2)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    dataset = sys.argv[1]
    datasets = dataset.split("+")
    out = output_folder(dataset, datasets)
    done = step_logger()
    con = connect()
    create_checked_view(con, datasets)
    rank_repeats(con, done)
    write_events(con, out, done)
    write_hourly_counts(con, out, done)
    write_quarantine(con, out, done)
    reconcile(con, out, done)


if __name__ == "__main__":
    main()
