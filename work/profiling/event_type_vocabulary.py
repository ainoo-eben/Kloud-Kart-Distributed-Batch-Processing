"""Detection query for finding F-01: event types by export layout.

Counts event_type values, and the event time range, separately for the two
clickstream layouts: year=/month= folders (old platform) and ingest_date=
folders (new platform). Each file is read with its own schema and only the
two columns needed, so no schema is inferred or merged across files.

Run inside the spark container:
    python /home/jovyan/work/profiling/event_type_vocabulary.py <dataset>
where <dataset> is a folder under /home/jovyan/data, for example "history".
"""

import sys
from collections import Counter
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

DATA_ROOT = Path("/home/jovyan/data")
LAYOUTS = {
    "old platform (year=/month=)": "year=*/month=*/*.parquet",
    "new platform (ingest_date=)": "ingest_date=*/*.parquet",
}


def profile(files: list[Path]) -> tuple[Counter, object, object]:
    counts: Counter = Counter()
    earliest = latest = None
    for path in files:
        table = pq.read_table(path, columns=["event_type", "event_ts"])
        for row in pc.value_counts(table["event_type"]).to_pylist():
            counts[row["values"]] += row["counts"]
        low, high = pc.min_max(table["event_ts"]).values()
        low, high = low.as_py(), high.as_py()
        earliest = low if earliest is None else min(earliest, low)
        latest = high if latest is None else max(latest, high)
    return counts, earliest, latest


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "history"
    clickstream = DATA_ROOT / dataset / "clickstream"
    for layout, pattern in LAYOUTS.items():
        files = sorted(clickstream.glob(pattern))
        counts, earliest, latest = profile(files)
        print(f"{layout}: {len(files):,} files, {sum(counts.values()):,} events")
        print(f"  event_ts range: {earliest} to {latest}")
        for event_type, count in counts.most_common():
            print(f"  {event_type:<12} {count:>12,}")


if __name__ == "__main__":
    main()
