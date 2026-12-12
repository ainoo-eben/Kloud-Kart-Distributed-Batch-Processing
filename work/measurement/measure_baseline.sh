#!/usr/bin/env bash
# Measure the analyst's Pandas script, unmodified, under the 2 GB "laptop" limit.
#
# Records, per run, in work/results/baseline/<UTC time>_scale_<scale>/:
#   summary.txt         plain-language result: survived or killed, peak memory,
#                       elapsed time, limits, and how to read each figure
#   memory_samples.txt  container memory every 0.5 s, with a header
#   stdout.txt          the script's own output
#   baseline_report.csv the script's report, if it gets that far
#
# Memory is read from the container's cgroup, so the figures hold even when the
# kernel kills the script: this shell survives the kill and reads them after.
#
# Run from the project root (Git Bash needs MSYS_NO_PATHCONV=1):
#   docker compose --profile baseline run --rm --entrypoint bash pandas \
#       /home/jovyan/work/measurement/measure_baseline.sh <dataset> <scale>
# <dataset> is a folder under /home/jovyan/data; <scale> is the --scale it was
# generated with, for example: measure_baseline.sh dev 0.02

set -u

DATASET="${1:?usage: measure_baseline.sh <dataset folder under /home/jovyan/data> <scale>}"
SCALE="${2:?usage: measure_baseline.sh <dataset folder under /home/jovyan/data> <scale>}"
SCRIPT=/home/jovyan/baseline/analyst_promo_report.py
DATA_DIR="/home/jovyan/data/${DATASET}"
CGROUP=/sys/fs/cgroup
SAMPLE_INTERVAL_S=0.5
STARTED_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)_scale_${SCALE//./_}"
OUT_DIR="/home/jovyan/work/results/baseline/${RUN_ID}"

if [ ! -d "$DATA_DIR" ]; then
    echo "MEASUREMENT FAILED: dataset folder $DATA_DIR does not exist" >&2
    exit 2
fi
mkdir -p "$OUT_DIR"
oom_kills_before=$(awk '$1 == "oom_kill" {print $2}' "$CGROUP/memory.events")

# Sample container memory in the background until the script ends.
start_s=$(date +%s.%N)
( while true; do
      echo "$(date +%s.%N) $(cat "$CGROUP/memory.current")"
      sleep "$SAMPLE_INTERVAL_S"
  done ) > "$OUT_DIR/memory_samples.raw" &
sampler_pid=$!

# Run the script exactly as shipped. The wrapper only adds the process's own
# peak resident memory at the end, which is printed if the script finishes.
python -c "
import resource, runpy, sys
sys.argv = ['$SCRIPT', '--data', '$DATA_DIR', '--out', '$OUT_DIR/baseline_report.csv']
runpy.run_path('$SCRIPT', run_name='__main__')
print('process_peak_rss_mib', round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024))
" > "$OUT_DIR/stdout.txt" 2>&1
exit_code=$?
end_s=$(date +%s.%N)

kill "$sampler_pid" 2>/dev/null
wait "$sampler_pid" 2>/dev/null

# Memory samples: seconds since start and MiB, with a header.
{
    echo "elapsed_s memory_mib"
    awk -v s="$start_s" '{printf "%.1f %d\n", $1 - s, $2 / 1048576}' "$OUT_DIR/memory_samples.raw"
} > "$OUT_DIR/memory_samples.txt"
rm "$OUT_DIR/memory_samples.raw"

# Figures for the summary, converted to readable units.
oom_kills=$(( $(awk '$1 == "oom_kill" {print $2}' "$CGROUP/memory.events") - oom_kills_before ))
limit_mib=$(( $(cat "$CGROUP/memory.max") / 1048576 ))
peak_mib=$(( $(cat "$CGROUP/memory.peak") / 1048576 ))
peak_pct=$(( 100 * peak_mib / limit_mib ))
cpus=$(awk '{printf "%g", $1 / $2}' "$CGROUP/cpu.max")
swap=$(cat "$CGROUP/memory.swap.max")
[ "$swap" = "0" ] && swap_text="no swap" || swap_text="swap $swap"
disk_mib=$(du -sb "$DATA_DIR" | awk '{printf "%.1f", $1 / 1048576}')
parquet_files=$(find "$DATA_DIR" -name "*.parquet" | wc -l)
elapsed=$(awk -v s="$start_s" -v e="$end_s" 'BEGIN {printf "%.1f", e - s}')
scale_pct=$(awk -v s="$SCALE" 'BEGIN {printf "%g", s * 100}')
process_peak=$(awk '$1 == "process_peak_rss_mib" {print $2 " MiB"}' "$OUT_DIR/stdout.txt")

if [ "$exit_code" -eq 0 ]; then
    result="SURVIVED"
elif [ "$exit_code" -eq 137 ] && [ "$oom_kills" -gt 0 ]; then
    result="KILLED - out of memory"
else
    result="FAILED - exit code $exit_code (see stdout.txt)"
fi

{
    echo "Pandas baseline run"
    echo "==================="
    echo "result:            $result"
    echo "scale:             $SCALE (${scale_pct}% of the full history)"
    echo "dataset:           $DATA_DIR"
    echo "data_on_disk:      $disk_mib MiB in $parquet_files Parquet files"
    echo "limits:            $cpus CPUs, $limit_mib MiB memory, $swap_text"
    echo "elapsed:           $elapsed s"
    echo "peak_memory:       $peak_mib MiB (${peak_pct}% of the limit)"
    echo "peak_process_rss:  ${process_peak:-not recorded (the script did not finish)}"
    echo "oom_kills:         $oom_kills"
    echo "exit_code:         $exit_code"
    echo "started_utc:       $STARTED_UTC"
    echo "python_pandas:     $(python --version 2>&1 | cut -d' ' -f2) / $(python -c 'import pandas; print(pandas.__version__)')"
    echo
    echo "How to read this"
    echo "- result: SURVIVED means the script finished and wrote baseline_report.csv."
    echo "  KILLED - out of memory means the kernel stopped it for exceeding the"
    echo "  memory limit (exit code 137 and at least one oom_kill)."
    echo "- peak_memory: the container's highest total memory use (its cgroup peak)."
    echo "  This is the figure the memory limit enforces, so it is the one to report."
    echo "- peak_process_rss: the script's own highest resident memory. It can differ"
    echo "  slightly from peak_memory because it counts shared pages, such as Python"
    echo "  libraries, that the kernel may charge to another container."
    echo "- memory_samples.txt: container memory every ${SAMPLE_INTERVAL_S} s since the start."
} > "$OUT_DIR/summary.txt"

cat "$OUT_DIR/summary.txt" | sed -n '3,12p'
exit "$exit_code"
