"""Check that every stop rule stops its step and publishes nothing.

For each fixture built by stop_rule_fixtures.py (one deliberate fault each):
run the step the fault belongs to, and require that it
  - exits with code 2,
  - names the broken rule in its message,
  - leaves `main` of every table the step writes on the same snapshot.
A new export with an added column is the one change the pipeline handles: its
step must publish and name the column it did not read.
A clean fixture first runs the whole pipeline and must publish, so the faults,
not the fixture, are what stop the steps.

The fixtures live in the container's /tmp and the tables in the `stop_test`
namespaces; both are deleted at the end. The raw exports are never read here.

Plain Python, no Spark of its own (so no second JVM competes for the
container's memory); each step runs as its own spark-submit. `main` is read
straight from each table's Iceberg metadata file.

Run inside the spark container:
    python /home/jovyan/work/checks/stop_rule_check.py
"""

import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

FIXTURES = Path("/tmp/kk_stop_rules")
WAREHOUSE = Path("/home/jovyan/lake/warehouse")
NAMESPACES = ["stop_test_curated", "stop_test_audit", "stop_test_marts"]
DATASET = "stop_test"
WORK = Path("/home/jovyan/work")
STOPPED_EXIT_CODE = 2

REFERENCE = ["stop_test_curated/products", "stop_test_curated/promotions"]
EVENTS = ["stop_test_curated/events", "stop_test_audit/quarantine"]
ORDER_LINES = [
    "stop_test_curated/order_lines",
    "stop_test_audit/quarantine",
    "stop_test_curated/finance_corrections",
]


@dataclass(frozen=True)
class Scenario:
    name: str
    job: str
    expected: str  # words the stop message (or, if handled, the output) must contain
    tables: list[str]  # tables the job writes: their `main` must not move if it stops
    exit_code: int = STOPPED_EXIT_CODE  # 0: the change is handled and the step publishes


SCENARIOS = [
    Scenario("duplicate_product", "build_reference", "listed more than once", REFERENCE),
    Scenario("promotion_ends_before_start", "build_reference", "ends before it starts", REFERENCE),
    Scenario("promotion_off_the_hour", "build_reference", "starts or ends off the hour", REFERENCE),
    Scenario("unknown_event_type", "build_events", "outside the known list", EVENTS),
    Scenario("negative_customer", "build_events", "negative customer_id", EVENTS),
    Scenario("differing_event_copies", "build_events", "copies differ beyond their arrival", EVENTS),
    Scenario("unknown_status", "build_order_lines", "unknown order status", ORDER_LINES),
    Scenario("unknown_channel", "build_order_lines", "unknown order channel", ORDER_LINES),
    Scenario("malformed_customer", "build_order_lines", "customer_id in an unexpected form", ORDER_LINES),
    Scenario("two_hour_gap", "build_order_lines", "order time neither seconds", ORDER_LINES),
    Scenario("status_goes_back_to_pending", "build_order_lines", "copies of a line differ", ORDER_LINES),
    Scenario("export_in_no_format", "build_order_lines", "neither known format", ORDER_LINES),
    Scenario("conflicting_corrections", "build_order_lines", "different amounts or reasons", ORDER_LINES),
    # Drill 2: a new export with a changed column must stop loudly, or be handled.
    Scenario("renamed_order_column", "build_order_lines", "column promo_code is missing", ORDER_LINES),
    Scenario(
        "changed_event_column_type", "build_events", "column price_pesewas is double, expected bigint", EVENTS
    ),
    Scenario("renamed_csv_column", "build_order_lines", "header is", ORDER_LINES),
    Scenario(
        "added_order_column", "build_order_lines", "new column loyalty_points", ORDER_LINES, exit_code=0
    ),
]
failures: list[str] = []


def check(condition: bool, message: str) -> None:
    print(f"  {'ok  ' if condition else 'FAIL'} {message}", flush=True)
    if not condition:
        failures.append(message)


def refs(table: str) -> dict[str, int]:
    """Each branch and tag of a table and its snapshot, from the current metadata file."""
    metadata = WAREHOUSE / table / "metadata"
    version = (metadata / "version-hint.text").read_text().strip()
    document = json.loads((metadata / f"v{version}.metadata.json").read_text())
    return {name: ref["snapshot-id"] for name, ref in document.get("refs", {}).items()}


def spark_submit(script: Path, args: list[str], scenario: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "KK_DATA_ROOT": str(FIXTURES / scenario)}
    return subprocess.run(
        ["spark-submit", "--driver-memory", "3g", str(script), *args], env=env, capture_output=True, text=True
    )


def clean_up() -> None:
    for namespace in NAMESPACES:
        shutil.rmtree(WAREHOUSE / namespace, ignore_errors=True)


def main() -> None:
    clean_up()
    print("building fixtures", flush=True)
    built = subprocess.run(
        [
            "spark-submit",
            "--driver-memory",
            "3g",
            str(WORK / "checks" / "stop_rule_fixtures.py"),
            str(FIXTURES),
        ],
        capture_output=True,
        text=True,
    )
    if built.returncode != 0:
        raise SystemExit(f"fixtures failed:\n{built.stderr[-3000:]}")

    try:
        print("\n=== clean fixture: the whole pipeline must publish", flush=True)
        clean = spark_submit(WORK / "jobs" / "run_pipeline.py", [DATASET], "clean")
        check(clean.returncode == 0, f"clean fixture published (exit {clean.returncode})")
        if clean.returncode != 0:
            print(clean.stdout[-2000:], clean.stderr[-2000:])
            raise SystemExit("the clean fixture must publish before any fault can be tested")

        for scenario in SCENARIOS:
            print(f"\n=== {scenario.name}: {scenario.job}", flush=True)
            before = {table: refs(table)["main"] for table in scenario.tables}
            branches_before = {name for name in refs(scenario.tables[0]) if name.startswith("run_")}
            result = spark_submit(WORK / "jobs" / f"{scenario.job}.py", [DATASET], scenario.name)
            stops = scenario.exit_code == STOPPED_EXIT_CODE
            line = next(
                (
                    line.strip()
                    for line in result.stdout.splitlines()
                    if (line.startswith("STOPPED") if stops else scenario.expected in line)
                ),
                "",
            )
            check(
                result.returncode == scenario.exit_code,
                f"exit code {result.returncode} (expected {scenario.exit_code})",
            )
            check(scenario.expected in line, f"message: {line}")
            for table in scenario.tables:
                moved = refs(table)["main"] != before[table]
                check(moved != stops, f"{table}: main {'published' if moved else 'unchanged'}")
            left = {name for name in refs(scenario.tables[0]) if name.startswith("run_")} - branches_before
            if stops:
                print(
                    f"  branch left on {scenario.tables[0]} for inspection: "
                    f"{', '.join(sorted(left)) or 'none (stopped before it was made)'}"
                )
            else:
                check(not left, f"{scenario.tables[0]}: no branch left after publishing")
            if result.returncode not in (0, STOPPED_EXIT_CODE):
                print(result.stderr[-2000:])
    finally:
        clean_up()
        shutil.rmtree(FIXTURES, ignore_errors=True)
        print("\ncleaned up: stop_test tables and fixtures deleted")

    if failures:
        print(f"\n{len(failures)} check(s) FAILED")
        sys.exit(1)
    print("\nall checks passed")


if __name__ == "__main__":
    main()
