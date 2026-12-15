#!/usr/bin/env bash
# Measure one Spark run inside the spark container, with its limits unchanged.
#
# Records, per run, in work/results/spark/<UTC time>_<label>/:
#   summary.txt         plain-language result: exit code, elapsed time, peak
#                       process memory, out-of-memory kills, limits, the Spark
#                       application id, and how to read each figure
#   stdout.txt          the job's own output
#   memory_samples.txt  container memory every 0.5 s, with a header: the total,
#                       and its two parts, process memory and file cache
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
# KK_DRIVER_MEMORY sets Spark's heap (spark-submit --driver-memory), 3g unless
# given: the pipeline refuses a larger heap (jobs/pipeline_run.py, MAX_HEAP).
# Runs measured before tuning step 4 used spark-defaults.conf's 4g.
#
# KK_SPARK_CONF adds Spark settings for one experiment, as space-separated
# key=value pairs passed to spark-submit --conf, e.g.
#   KK_SPARK_CONF="spark.sql.adaptive.enabled=false"
# They are recorded in summary.txt.
#
# KK_RUNNER=duckdb runs the script with plain Python and the pinned DuckDB
# instead of spark-submit (measurement/single_machine_events.py); there is no
# Spark event log, so stages.txt is not written.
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

# The container's total memory counts the file cache, which the kernel frees
# when it needs room, so a full total does not mean a run was short of memory.
# Process memory ("anon" in memory.stat) is what the kernel cannot free, and
# what an out-of-memory kill is about.
oom_kills() { awk '$1 == "oom_kill" {print $2}' "$CGROUP/memory.events"; }
oom_before=$(oom_kills)

start_s=$(date +%s.%N)
( while true; do
      echo "$(date +%s.%N) $(cat "$CGROUP/memory.current")" \
           "$(awk '$1 == "anon" || $1 == "file" {printf "%s ", $2}' "$CGROUP/memory.stat")"
      sleep "$SAMPLE_INTERVAL_S"
  done ) > "$OUT_DIR/memory_samples.raw" &
sampler_pid=$!

DUCKDB_PATH=/home/jovyan/lake/tools/duckdb-1.5.6
if [ "${KK_RUNNER:-spark}" = duckdb ]; then
    heap_args=()
    runner=(python)
    engine="DuckDB (python, PYTHONPATH=$DUCKDB_PATH)"
else
    heap_args=(--driver-memory "${KK_DRIVER_MEMORY:-3g}")
    for setting in ${KK_SPARK_CONF:-}; do heap_args+=(--conf "$setting"); done
    runner=(spark-submit)
    engine="Spark"
fi
KK_STEP_LOG="$OUT_DIR/steps.tsv" PYTHONPATH="$DUCKDB_PATH${PYTHONPATH:+:$PYTHONPATH}" \
    "${runner[@]}" "${heap_args[@]}" "$SCRIPT" "$@" > "$OUT_DIR/stdout.txt" 2> "$OUT_DIR/stderr.txt"
exit_code=$?
end_s=$(date +%s.%N)

kill "$sampler_pid" 2>/dev/null
wait "$sampler_pid" 2>/dev/null

{
    echo "elapsed_s total_mib process_mib file_cache_mib"
    awk -v s="$start_s" '{printf "%.1f %d %d %d\n", $1 - s, $2 / 1048576, $3 / 1048576, $4 / 1048576}' \
        "$OUT_DIR/memory_samples.raw"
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

oom_during=$(( $(oom_kills) - oom_before ))
limit_mib=$(( $(cat "$CGROUP/memory.max") / 1048576 ))
peak_of() { awk -v c="$1" 'NR > 1 && $c > m {m = $c} END {print m + 0}' "$OUT_DIR/memory_samples.txt"; }
first_of() { awk -v c="$1" 'NR == 2 {print $c}' "$OUT_DIR/memory_samples.txt"; }
process_peak=$(peak_of 3)
process_pct=$(( 100 * process_peak / limit_mib ))
total_peak=$(peak_of 2)
cpus=$(awk '{printf "%g", $1 / $2}' "$CGROUP/cpu.max")
elapsed=$(awk -v s="$start_s" -v e="$end_s" 'BEGIN {printf "%.1f", e - s}')
case "$exit_code" in
    0) result=$([ "$engine" = Spark ] && echo "PUBLISHED" || echo "FINISHED (plain Parquet, nothing published to the lake)") ;;
    2) result="STOPPED by a stop rule (see stdout.txt)" ;;
    *) result="FAILED - exit code $exit_code (see stderr_tail.txt)" ;;
esac

{
    echo "$engine run"
    echo "========="
    echo "result:            $result"
    echo "command:           ${runner[*]} ${heap_args[*]} ${SCRIPT#$WORK/} $*"
    echo "spark_heap:        $([ "$engine" = Spark ] && echo "${KK_DRIVER_MEMORY:-3g}" || echo "n/a")"
    echo "spark_conf:        ${KK_SPARK_CONF:-none beyond the defaults}"
    echo "elapsed:           $elapsed s"
    echo "process_memory:    peak $process_peak MiB (${process_pct}% of the limit); $(first_of 3) MiB before the job started"
    echo "total_memory:      peak $total_peak MiB, file cache included; $(first_of 2) MiB before the job started"
    echo "oom_kills:         $oom_during during this run"
    echo "limits:            $cpus CPUs, $limit_mib MiB memory"
    echo "spark_app_id:      ${app_id:-not found}"
    echo "exit_code:         $exit_code"
    echo "started_utc:       $STARTED_UTC"
    echo "git_commit:        ${KK_COMMIT:-not given (set KK_COMMIT, see the header)}"
    echo
    echo "How to read this"
    echo "- elapsed: from just before spark-submit starts to the moment it exits,"
    echo "  including JVM start-up and session creation."
    echo "- process_memory: the highest process memory ('anon' in the container's"
    echo "  memory.stat) sampled every ${SAMPLE_INTERVAL_S} s: memory the kernel cannot free,"
    echo "  so the figure that decides an out-of-memory kill. A spike shorter than"
    echo "  the interval can be missed. It includes Jupyter, which also runs in the"
    echo "  container: see 'before the job started'."
    echo "- total_memory: process memory plus the file cache. The kernel frees the"
    echo "  cache when it needs room, so a total at the limit is not a shortage."
    echo "- oom_kills: the container's out-of-memory kill count (memory.events)"
    echo "  after the run minus before it."
    echo "- spark_app_id: open it in the history server (docker compose --profile"
    echo "  history up -d spark-history, then http://localhost:18080) for the stages."
    echo "- stages.txt: the same stages as text, matched to pipeline steps."
} > "$OUT_DIR/summary.txt"

sed -n '3,12p' "$OUT_DIR/summary.txt"
exit "$exit_code"
