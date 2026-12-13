#!/usr/bin/env bash
# Measure one Spark run inside the spark container, with its limits unchanged.
#
# Records, per run, in work/results/spark/<UTC time>_<label>/:
#   summary.txt         plain-language result: exit code, elapsed time, peak
#                       memory, limits, the Spark application id, and how to
#                       read each figure
#   stdout.txt          the job's own output
#   memory_samples.txt  container memory every 0.5 s, with a header
#   steps.tsv           each pipeline step's name, start and end (epoch s)
#   stages.txt          per step and per stage, from Spark's event log
#                       (work/measurement/stage_report.py)
#
# Run from the project root (Git Bash needs MSYS_NO_PATHCONV=1). The commit is
# passed in because the repository is not mounted in the container; "-dirty"
# marks uncommitted changes:
#   docker compose exec -T -e KK_COMMIT="$(git describe --always --dirty)" spark \
#       bash /home/jovyan/work/measurement/measure_spark.sh \
#       <label> <script under /home/jovyan/work> [arguments...]
# for example:
#   ... measure_spark.sh full_rebuild jobs/run_pipeline.py history
#   ... measure_spark.sh month_2026_02 jobs/run_pipeline.py history 2026-02
#
# Run one measurement at a time, with no other Spark job running: the time and
# memory are the whole container's.

set -u

LABEL="${1:?usage: measure_spark.sh <label> <script under /home/jovyan/work> [arguments...]}"
SCRIPT="/home/jovyan/work/${2:?usage: measure_spark.sh <label> <script> [arguments...]}"
shift 2
WORK=/home/jovyan/work
EVENT_LOGS=/home/jovyan/lake/spark-events
CGROUP=/sys/fs/cgroup
SAMPLE_INTERVAL_S=0.5
STARTED_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
OUT_DIR="$WORK/results/spark/$(date -u +%Y%m%dT%H%M%SZ)_${LABEL}"

if [ ! -f "$SCRIPT" ]; then
    echo "MEASUREMENT FAILED: $SCRIPT does not exist" >&2
    exit 2
fi
others=$(pgrep -f org.apache.spark.deploy.SparkSubmit | wc -l)
if [ "$others" -gt 0 ]; then
    echo "MEASUREMENT REFUSED: $others Spark job(s) already running" >&2
    exit 2
fi
mkdir -p "$OUT_DIR"
marker=$(mktemp)   # event logs newer than this belong to this run

start_s=$(date +%s.%N)
( while true; do
      echo "$(date +%s.%N) $(cat "$CGROUP/memory.current")"
      sleep "$SAMPLE_INTERVAL_S"
  done ) > "$OUT_DIR/memory_samples.raw" &
sampler_pid=$!

KK_STEP_LOG="$OUT_DIR/steps.tsv" spark-submit "$SCRIPT" "$@" > "$OUT_DIR/stdout.txt" 2> "$OUT_DIR/stderr.txt"
exit_code=$?
end_s=$(date +%s.%N)

kill "$sampler_pid" 2>/dev/null
wait "$sampler_pid" 2>/dev/null

{
    echo "elapsed_s memory_mib"
    awk -v s="$start_s" '{printf "%.1f %d\n", $1 - s, $2 / 1048576}' "$OUT_DIR/memory_samples.raw"
} > "$OUT_DIR/memory_samples.txt"
rm "$OUT_DIR/memory_samples.raw"
# Keep only the last lines of stderr: Spark's warnings, and the error if it failed.
tail -n 200 "$OUT_DIR/stderr.txt" > "$OUT_DIR/stderr_tail.txt" && rm "$OUT_DIR/stderr.txt"

event_log=$(find "$EVENT_LOGS" -maxdepth 1 -newer "$marker" -name 'eventlog_v2_*' | sort | tail -n 1)
rm -f "$marker"
app_id=${event_log##*eventlog_v2_}
if [ -n "$event_log" ]; then
    python "$WORK/measurement/stage_report.py" "$event_log" "$OUT_DIR/steps.tsv" > "$OUT_DIR/stages.txt" 2>&1
fi

limit_mib=$(( $(cat "$CGROUP/memory.max") / 1048576 ))
peak_mib=$(awk 'NR > 1 && $2 > m {m = $2} END {print m + 0}' "$OUT_DIR/memory_samples.txt")
first_mib=$(awk 'NR == 2 {print $2}' "$OUT_DIR/memory_samples.txt")
peak_pct=$(( 100 * peak_mib / limit_mib ))
cpus=$(awk '{printf "%g", $1 / $2}' "$CGROUP/cpu.max")
elapsed=$(awk -v s="$start_s" -v e="$end_s" 'BEGIN {printf "%.1f", e - s}')
case "$exit_code" in
    0) result="PUBLISHED" ;;
    2) result="STOPPED by a stop rule (see stdout.txt)" ;;
    *) result="FAILED - exit code $exit_code (see stderr_tail.txt)" ;;
esac

{
    echo "Spark run"
    echo "========="
    echo "result:            $result"
    echo "command:           spark-submit ${SCRIPT#$WORK/} $*"
    echo "elapsed:           $elapsed s"
    echo "peak_memory:       $peak_mib MiB (${peak_pct}% of the limit); $first_mib MiB before the job started"
    echo "limits:            $cpus CPUs, $limit_mib MiB memory"
    echo "spark_app_id:      ${app_id:-not found}"
    echo "exit_code:         $exit_code"
    echo "started_utc:       $STARTED_UTC"
    echo "git_commit:        ${KK_COMMIT:-not given (set KK_COMMIT, see the header)}"
    echo
    echo "How to read this"
    echo "- elapsed: from just before spark-submit starts to the moment it exits,"
    echo "  including JVM start-up and session creation."
    echo "- peak_memory: the highest container memory sampled every ${SAMPLE_INTERVAL_S} s"
    echo "  during the run. The container also runs Jupyter, whose share is the"
    echo "  'before the job started' figure."
    echo "- spark_app_id: open it in the history server (docker compose --profile"
    echo "  history up -d spark-history, then http://localhost:18080) for the stages."
    echo "- stages.txt: the same stages as text, matched to pipeline steps."
} > "$OUT_DIR/summary.txt"

sed -n '3,9p' "$OUT_DIR/summary.txt"
exit "$exit_code"
