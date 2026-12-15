#!/usr/bin/env bash
# T25: start the whole replay pipeline on one machine, in order:
#   Kafka + MongoDB (docker compose) -> topics -> stations -> Spark jobs Q1-Q4 (replay)
#   -> replay producer -> dashboard.
#
# Usage:
#   ./scripts/run_all.sh                  # full run; Ctrl+C stops every process it started
#   ./scripts/run_all.sh --smoke          # ~2 min replay of 17-18 Jan 2022, then checks MongoDB counts
#   ./scripts/run_all.sh --start 2021-12-01 --end 2021-12-31 --rate 5000 --no-dashboard
#   ./scripts/run_all.sh --batch          # also run Beesan's Spark SQL batch B0-B5 first
#                                         # (with --smoke: on the sample file, into mawsim_smoke)
#   ./scripts/run_all.sh --fresh --start 2007-12-01 --end 2008-02-29 --rate 4000
#                                         # new checkpoints, jobs read only new Kafka messages: needed to
#                                         # replay an OLDER season after a newer one (else the watermark
#                                         # of the newer run drops every row as late)
#
# The Spark jobs come from streaming/ (Ansam's repo, pulled in with git subtree). Until that folder
# exists, --smoke uses smoke/smoke_stream.py instead (same Kafka -> window -> MongoDB path), and a
# full run starts the producer and the dashboard without Spark jobs.
#
# Environment: PYTHON (default .venv/bin/python, else python3), MONGO_URI, KAFKA_BOOTSTRAP,
# CHECKPOINT_DIR (default ./checkpoints), LOG_DIR (default ./logs/run_all), SPARK_WARMUP_S (default 45).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

SMOKE=0
BATCH=0
FRESH=0
DASHBOARD=1
START=""
END=""
RATE=""

usage() { sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
  case "$1" in
    --smoke) SMOKE=1 ;;
    --batch) BATCH=1 ;;
    --fresh) FRESH=1 ;;
    --no-dashboard) DASHBOARD=0 ;;
    --start) START="$2"; shift ;;
    --end) END="$2"; shift ;;
    --rate) RATE="$2"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage; exit 2 ;;
  esac
  shift
done

if [ "$SMOKE" = 1 ]; then
  # 2 days x 24 h x 969 stations = 46,512 messages; at 400 msg/s that is ~2 min
  START="${START:-2022-01-17}"; END="${END:-2022-01-18}"; RATE="${RATE:-400}"; DASHBOARD=0
else
  # the demo nights (frost 16-18 Jan, rain storm 19 Jan); see docs/DEMO.md
  START="${START:-2022-01-16}"; END="${END:-2022-01-19}"; RATE="${RATE:-2000}"
fi

if [ -n "${PYTHON:-}" ]; then PY="$PYTHON"
elif [ -x "$ROOT/.venv/bin/python" ]; then PY="$ROOT/.venv/bin/python"
else PY="$(command -v python3)"; fi

# Spark's Python workers must use the driver's interpreter (else PYTHON_VERSION_MISMATCH in Q1/Q3 UDFs)
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$PY}" PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PY}"
export MONGO_URI="${MONGO_URI:-mongodb://localhost:27017}"
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
export CHECKPOINT_DIR="${CHECKPOINT_DIR:-$ROOT/checkpoints}"
JOB_ARGS=(--stream replay)
if [ "$FRESH" = 1 ]; then
  # own checkpoints (and Q1 Bloom filter / Q4 sketch, which live there too); start at the end of each topic
  export CHECKPOINT_DIR="$CHECKPOINT_DIR/run-$(date +%Y%m%dT%H%M%S)"
  JOB_ARGS+=(--starting-offsets latest)
fi
LOG_DIR="${LOG_DIR:-$ROOT/logs/run_all}"
SPARK_WARMUP_S="${SPARK_WARMUP_S:-45}"
mkdir -p "$LOG_DIR" "$CHECKPOINT_DIR"

step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
warn() { printf '\033[33mwarning:\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }

PIDS=()
cleanup() {
  local code=$?
  if [ ${#PIDS[@]} -gt 0 ]; then
    echo; echo "Stopping ${#PIDS[@]} background process(es)..."
    for p in "${PIDS[@]}"; do kill -TERM "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
  fi
  echo "Logs: $LOG_DIR   (Kafka and MongoDB keep running; stop them with: docker compose down)"
  exit $code
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# ------------------------------------------------------------------ checks -----------------
step "Checks"
command -v docker >/dev/null || die "Docker is not installed."
docker info >/dev/null 2>&1 || die "Docker is not running. Start Docker Desktop and try again."
"$PY" -c "import pyspark, confluent_kafka, pymongo" 2>/dev/null \
  || die "Python packages missing for $PY. Run: pip install -r requirements.txt"

if [ -z "${JAVA_HOME:-}" ] && [ -x /usr/libexec/java_home ]; then
  JAVA_HOME="$(/usr/libexec/java_home -v 17 2>/dev/null || true)"
  [ -n "$JAVA_HOME" ] && export JAVA_HOME
fi
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"
command -v "$JAVA_BIN" >/dev/null || die "Java not found. Install Java 17 (Spark 3.5 needs it)."
JAVA_VER="$("$JAVA_BIN" -version 2>&1 | awk -F'"' '/version/ {print $2; exit}')"
case "$JAVA_VER" in
  17*) echo "Java $JAVA_VER" ;;
  *) warn "Java $JAVA_VER found; Spark 3.5 is tested here with Java 17 (set JAVA_HOME)." ;;
esac
echo "Python $("$PY" -c 'import sys; print(sys.version.split()[0])') ($PY)"

# a MongoDB installed on the laptop itself takes 127.0.0.1:27017 before Docker (docs/DEMO.md)
if command -v lsof >/dev/null; then
  if lsof -nP -iTCP:27017 -sTCP:LISTEN 2>/dev/null | awk 'NR>1 {print $1}' | grep -qx mongod; then
    die "A local mongod listens on port 27017 and hides the Docker MongoDB. Stop it first (see docs/DEMO.md)."
  fi
fi

# ------------------------------------------------------------------ infrastructure ---------
step "Kafka + MongoDB"
docker compose up -d --wait
step "Kafka topics"
./scripts/create_topics.sh 2>&1 | grep -v WARNING > "$LOG_DIR/topics.log"
tr '\n' ' ' < "$LOG_DIR/topics.log"; echo
step "Stations -> MongoDB"
"$PY" scripts/load_stations.py

# ------------------------------------------------------------------ batch (Beesan) ---------
if [ "$BATCH" = 1 ]; then
  if [ ! -d analytics/batch ]; then
    echo "analytics/batch not found; skipping the batch" >&2
  else
    BATCH_ARGS=()
    BATCH_DB="${MONGO_DB:-mawsim}"
    if [ "$SMOKE" = 1 ]; then
      BATCH_ARGS=(--input "$ROOT/data/sample/power_hourly_sample.parquet")
      BATCH_DB=mawsim_smoke
    fi
    step "Spark SQL batch B0-B5 -> $BATCH_DB (log $LOG_DIR/batch.log)"
    # ${arr[@]+...}: an empty array is an error under set -u in bash 3.2
    if ! MONGO_DB="$BATCH_DB" PYTHONPATH="$ROOT/analytics${PYTHONPATH:+:$PYTHONPATH}" \
        "$PY" -m batch.run_all ${BATCH_ARGS[@]+"${BATCH_ARGS[@]}"} > "$LOG_DIR/batch.log" 2>&1; then
      tail -20 "$LOG_DIR/batch.log" >&2
      echo "batch failed; see $LOG_DIR/batch.log" >&2
      exit 1
    fi
    grep -E '^\[B[0-9]\]|^\[Mongo\]' "$LOG_DIR/batch.log" || true
  fi
fi

# ------------------------------------------------------------------ Spark jobs -------------
start_bg() {  # name, command...
  local name="$1"; shift
  "$@" > "$LOG_DIR/$name.log" 2>&1 &
  PIDS+=($!)
  echo "started $name (pid $!, log $LOG_DIR/$name.log)"
}

STREAMING=0
if [ -d streaming/mawsim_streaming/jobs ]; then
  STREAMING=1
  export PYTHONPATH="$ROOT/streaming:$ROOT/analytics${PYTHONPATH:+:$PYTHONPATH}"
  step "Spark jobs Q1-Q4 (replay)"
  [ -f streaming/scripts/create_indexes.py ] && "$PY" streaming/scripts/create_indexes.py
  for job in q1_clean q2_windows q3_state q4_governorates; do
    if [ -f "streaming/mawsim_streaming/jobs/$job.py" ]; then
      start_bg "$job" "$PY" -m "mawsim_streaming.jobs.$job" "${JOB_ARGS[@]}"
    else
      warn "streaming/mawsim_streaming/jobs/$job.py not found, skipped"
    fi
  done
  echo "waiting ${SPARK_WARMUP_S}s for the Spark jobs to subscribe to Kafka..."
  sleep "$SPARK_WARMUP_S"
  [ ${#PIDS[@]} -gt 0 ] || die "no Spark job found under streaming/mawsim_streaming/jobs"
  for p in "${PIDS[@]}"; do
    kill -0 "$p" 2>/dev/null || die "a Spark job exited early; see the logs in $LOG_DIR"
  done
else
  warn "streaming/ is not integrated yet (Ansam's repo): no Q1-Q4 jobs."
fi

# ------------------------------------------------------------------ smoke mode -------------
if [ "$SMOKE" = 1 ]; then
  step "Replay $START -> $END at $RATE msg/s"
  "$PY" producers/replay_producer.py --start "$START" --end "$END" --rate "$RATE" --no-control \
    2>&1 | tee "$LOG_DIR/replay_producer.log"
  if [ "$STREAMING" = 1 ]; then
    echo "waiting 60s for the jobs to finish the last micro-batches..."
    sleep 60
    MODE=streaming
  else
    step "Fallback stream: smoke/smoke_stream.py (Kafka -> 12 h frost window -> mawsim_smoke)"
    docker exec mawsim-mongo mongosh --quiet mawsim_smoke --eval 'db.dropDatabase()' >/dev/null
    rm -rf "$CHECKPOINT_DIR/smoke"
    SMOKE_CKPT="$CHECKPOINT_DIR/smoke" SMOKE_SECONDS="${SMOKE_SECONDS:-90}" \
      "$PY" smoke/smoke_stream.py > "$LOG_DIR/smoke_stream.log" 2>&1 \
      || warn "smoke_stream.py exited with an error; see $LOG_DIR/smoke_stream.log"
    grep -E '^(batch|last progress)' "$LOG_DIR/smoke_stream.log" | tail -n 5 || true
    MODE=fallback
  fi
  step "MongoDB counts"
  "$PY" scripts/smoke_check.py --mode "$MODE" --start "$START" --end "$END"
  exit $?
fi

# ------------------------------------------------------------------ full run ---------------
step "Replay producer: $START -> $END at $RATE msg/s"
start_bg replay_producer "$PY" producers/replay_producer.py --start "$START" --end "$END" --rate "$RATE"

if [ "$DASHBOARD" = 1 ]; then
  step "Dashboard: http://localhost:8501   (Ctrl+C stops everything)"
  "$PY" -m streamlit run dashboard/app.py --server.headless true
else
  step "Running. Ctrl+C stops everything."
  wait
fi
