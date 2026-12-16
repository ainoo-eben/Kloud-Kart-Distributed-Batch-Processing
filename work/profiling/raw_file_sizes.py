"""Size, row groups and rows of every raw clickstream file, per platform.

Reads only the Parquet footer of each file (no data). It answers ADR-005's
question: how large are the files a full rebuild reads, and can a large one be
split across tasks (a Parquet file splits only at row-group boundaries)?

Run inside the spark container:
    python /home/jovyan/work/profiling/raw_file_sizes.py <dataset>
where <dataset> is a folder under /home/jovyan/data, for example "history".
"""

import statistics
import sys
from pathlib import Path

import pyarrow.parquet as pq

DATA_ROOT = Path("/home/jovyan/data")
MIB = 1024 * 1024
PLATFORMS = (
    ("old platform", "year=*/month=*/*.parquet"),
    ("new platform", "ingest_date=*/*.parquet"),
)


def describe(name: str, files: list[Path]) -> str:
    sizes = [path.stat().st_size / MIB for path in files]
    footers = [pq.read_metadata(path) for path in files]
    row_groups = [footer.num_row_groups for footer in footers]
    rows = [footer.num_rows for footer in footers]
    return (
        f"{name}: {len(files):,} files, {sum(sizes):,.0f} MiB in all, "
        f"median {statistics.median(sizes):.2f} MiB, largest {max(sizes):.1f} MiB, "
        f"row groups per file {min(row_groups)} to {max(row_groups)}, "
        f"rows per file median {statistics.median(rows):,.0f}, largest {max(rows):,}"
    )


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__.strip().splitlines()[-2].strip())
    base = DATA_ROOT / sys.argv[1] / "clickstream"
    print(
        f"raw clickstream file sizes, {sys.argv[1]} "
        "(old platform: year=/month= folders; new platform: ingest_date= folders)"
    )
    for name, pattern in PLATFORMS:
        print(describe(name, sorted(base.glob(pattern))))


if __name__ == "__main__":
    main()
