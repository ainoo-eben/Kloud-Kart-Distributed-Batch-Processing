"""Inventory every schema variant in the raw exports.

Reads only the Parquet footer of each file (no data), groups files that share
an identical schema, and prints each variant with its file count and the first
and last partition folder it appears in. The CSV files are shown by header and
first data row. Nothing is inferred across files: each footer is read on its own.

Run inside the spark container:
    python /home/jovyan/work/profiling/schema_inventory.py <dataset>
where <dataset> is a folder under /home/jovyan/data, for example "history".
"""

import sys
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq

DATA_ROOT = Path("/home/jovyan/data")
PARQUET_SOURCES = ("clickstream", "orders", "reference")
CSV_FILES = ("reference/promotions.csv", "corrections/finance_corrections.csv")


def schema_text(path: Path) -> str:
    """One line per column: name, type and whether nulls are allowed."""
    schema = pq.read_schema(path)
    return "\n".join(
        f"    {field.name:<16} {str(field.type):<28} {'nullable' if field.nullable else 'not null'}"
        for field in schema
    )


def partition_of(path: Path, source_dir: Path) -> str:
    """The partition folder(s) between the source folder and the file."""
    parts = path.relative_to(source_dir).parts[:-1]
    return "/".join(parts) if parts else "(top level)"


def inventory_parquet(source_dir: Path) -> None:
    variants: dict[str, list[Path]] = defaultdict(list)
    for path in sorted(source_dir.rglob("*.parquet")):
        variants[schema_text(path)].append(path)
    total = sum(len(files) for files in variants.values())
    print(f"\n=== {source_dir.name}: {total:,} files, {len(variants)} schema variant(s)")
    for number, (text, files) in enumerate(variants.items(), start=1):
        partitions = sorted({partition_of(path, source_dir) for path in files})
        print(
            f"\n  variant {number}: {len(files):,} files in {len(partitions):,} folder(s), "
            f"from {partitions[0]} to {partitions[-1]}"
        )
        print(text)


def show_csv(path: Path) -> None:
    with path.open(encoding="utf-8") as handle:
        header, first_row = handle.readline().rstrip(), handle.readline().rstrip()
        rows = 1 + sum(1 for _ in handle)
    print(f"\n=== {path.relative_to(path.parents[1])}: {rows:,} data rows")
    print(f"    header:    {header}")
    print(f"    first row: {first_row}")


def main() -> None:
    dataset = DATA_ROOT / (sys.argv[1] if len(sys.argv) > 1 else "history")
    for source in PARQUET_SOURCES:
        inventory_parquet(dataset / source)
    for csv_file in CSV_FILES:
        show_csv(dataset / csv_file)


if __name__ == "__main__":
    main()
