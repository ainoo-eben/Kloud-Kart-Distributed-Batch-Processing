#!/usr/bin/env bash
# Measure the analyst's Pandas script, unmodified, under the 2 GB "laptop" limit.
#
# Records, per run, in work/results/baseline/<run_id>/:
#   summary.txt         exit code, elapsed time, peak memory, out-of-memory kills
#   memory_samples.txt  container memory every 0.5 s ("<epoch seconds> <bytes>")
#   stdout.txt          the script's own output
#   baseline_report.csv the script's report, if it gets that far
#
# Memory is read from the container's cgroup, so the figures hold even when the
# kernel kills the script: this shell survives the kill and reads them after.
#
# Run from the project root (Git Bash needs MSYS_NO_PATHCONV=1):
#   docker compose --profile baseline run --rm --entrypoint bash pandas \
#       /home/jovyan/work/measurement/measure_baseline.sh <dataset>
# where <dataset> is a folder under /home/jovyan/data, for example "dev".

set -u

DATASET="${1:?usage: measure_baseline.sh <dataset folder under /home/jovyan/data>}"
SCRIPT=/home/jovyan/baseline/analyst_promo_report.py
DATA_DIR="/home/jovyan/data/${DATASET}"
CGROUP=/sys/fs/cgroup
SAMPLE_INTERVAL_S=0.5
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)_${DATASET}"
OUT_DIR="/home/jovyan/work/results/baseline/${RUN_ID}"

if [ ! -d "$DATA_DIR" ]; then
    echo "MEASUREMENT FAILED: dataset folder $DATA_DIR does not exist" >&2
    exit 2
fi
mkdir -p "$OUT_DIR"
oom_kills_before=$(awk '$1 == "oom_kill" {print $2}' "$CGROUP/memory.events")

# Sample container memory in the background until the script ends.
( while true; do
      echo "$(date +%s.%N) $(cat "$CGROUP/memory.current")"
      sleep "$SAMPLE_INTERVAL_S"
  done ) > "$OUT_DIR/memory_samples.txt" &
sampler_pid=$!

# Run the script exactly as shipped. The wrapper only adds the process's own
# peak resident memory at the end, which is printed if the script finishes.
start_s=$(date +%s.%N)
python -c "
import resource, runpy, sys
sys.argv = ['$SCRIPT', '--data', '$DATA_DIR', '--out', '$OUT_DIR/baseline_report.csv']
runpy.run_path('$SCRIPT', run_name='__main__')
print('process_peak_rss_mib', round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1))
" > "$OUT_DIR/stdout.txt" 2>&1
exit_code=$?
end_s=$(date +%s.%N)

kill "$sampler_pid" 2>/dev/null
wait "$sampler_pid" 2>/dev/null

oom_kills_after=$(awk '$1 == "oom_kill" {print $2}' "$CGROUP/memory.events")
peak_bytes=$(cat "$CGROUP/memory.peak")
process_peak=$(awk '$1 == "process_peak_rss_mib" {print $2}' "$OUT_DIR/stdout.txt")

{
    echo "run_id                 $RUN_ID"
    echo "dataset                $DATA_DIR"
    echo "files_on_disk_bytes    $(du -sb "$DATA_DIR" | cut -f1)"
    echo "memory_limit_bytes     $(cat "$CGROUP/memory.max")"
    echo "cpu_limit              $(cat "$CGROUP/cpu.max")"
    echo "python                 $(python --version 2>&1)"
    echo "pandas                 $(python -c 'import pandas; print(pandas.__version__)')"
    echo "exit_code              $exit_code"
    echo "elapsed_s              $(awk -v s="$start_s" -v e="$end_s" 'BEGIN {printf "%.1f", e - s}')"
    echo "cgroup_peak_mib        $((peak_bytes / 1024 / 1024))"
    echo "process_peak_rss_mib   ${process_peak:-not recorded (script did not finish)}"
    echo "oom_kills_during_run   $((oom_kills_after - oom_kills_before))"
} | tee "$OUT_DIR/summary.txt"

exit "$exit_code"
