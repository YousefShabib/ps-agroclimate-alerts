#!/usr/bin/env bash
# T29: checkpoint / restart test. Runs Q1 + Q2 twice on the same mock data:
#   1) baseline, never interrupted           -> MongoDB database mawsim_base
#   2) killed with SIGTERM mid-way, restarted with the SAME checkpoints -> mawsim_restart
# then compares the two (scripts/compare_runs.py). Needs: docker containers running, venv active.
#   ./scripts/restart_test.sh            (about 6-8 minutes)
set -uo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$PWD:${PYTHONPATH:-}"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
HOURS="${HOURS:-240}"
EXPECTED=$((HOURS * 20))
KAFKA="docker exec mawsim-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
mkdir -p logs

mongo_count() { docker exec mawsim-mongo mongosh --quiet "$1" --eval "db.$2.countDocuments()" 2>/dev/null | tr -d '\r ' | tail -n 1; }
clean_topic_count() {
  docker exec mawsim-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
    --topic weather.clean.replay 2>/dev/null | awk -F: '{s+=$3} END {print s+0}'
}
reset_topics() {
  for t in weather.hourly weather.clean.replay; do $KAFKA --delete --topic "$t" >/dev/null 2>&1; done
  sleep 8
  for t in weather.hourly weather.clean.replay; do
    for try in 1 2 3 4 5; do $KAFKA --create --topic "$t" --partitions 6 --replication-factor 1 >/dev/null 2>&1 && break; sleep 5; done
  done
}
start_jobs() {
  python -m mawsim_streaming.jobs.q1_clean --stream replay --stations-csv mock/mock_stations.csv \
    --max-offsets 500 >> "logs/$1_q1.log" 2>&1 &
  Q1=$!
  python -m mawsim_streaming.jobs.q2_windows --stream replay >> "logs/$1_q2.log" 2>&1 &
  Q2=$!
}
stop_jobs() {
  kill -TERM "$Q1" "$Q2" 2>/dev/null
  for i in $(seq 1 30); do kill -0 "$Q1" 2>/dev/null || kill -0 "$Q2" 2>/dev/null || return 0; sleep 1; done
  kill -KILL "$Q1" "$Q2" 2>/dev/null
}
wait_readings() {
  for i in $(seq 1 "$3"); do c=$(mongo_count "$1" readings_hourly); [ "${c:-0}" -ge "$2" ] && return 0; sleep 2; done
  return 1
}
fresh_run() {
  export MONGO_DB="$1" CHECKPOINT_DIR="$2"
  rm -rf "$CHECKPOINT_DIR" "./checkpoints/bloom-replay.bin"
  docker exec mawsim-mongo mongosh --quiet "$1" --eval 'db.dropDatabase()' >/dev/null
  python scripts/create_indexes.py >/dev/null
  reset_topics
  python mock/mock_producer.py --hours "$HOURS" --dup-rate 0.02 | tail -n 1
}

echo "=== 1/2 baseline (never interrupted) ==="
fresh_run mawsim_base ./checkpoints_base
rm -f logs/rt_base_q1.log logs/rt_base_q2.log
start_jobs rt_base
wait_readings mawsim_base "$EXPECTED" 150 || echo "WARNING: baseline did not reach $EXPECTED readings in 300 s"
sleep 45
stop_jobs
CLEAN_BASE=$(clean_topic_count)
echo "baseline: readings=$(mongo_count mawsim_base readings_hourly) windows=$(mongo_count mawsim_base window_aggregates) alerts=$(mongo_count mawsim_base alerts) clean_topic=$CLEAN_BASE"

echo "=== 2/2 killed mid-way, then restarted with the same checkpoints ==="
fresh_run mawsim_restart ./checkpoints_restart
rm -f logs/rt_restart_q1.log logs/rt_restart_q2.log
start_jobs rt_restart
wait_readings mawsim_restart 1000 100 || echo "WARNING: Q1 never reached 1000 readings"
echo "killing Q1 and Q2 with SIGTERM at $(mongo_count mawsim_restart readings_hourly) of $EXPECTED readings ..."
stop_jobs
sleep 3
echo "restarting Q1 and Q2 with the same checkpoints ..."
start_jobs rt_restart
wait_readings mawsim_restart "$EXPECTED" 200 || echo "WARNING: restarted run did not reach $EXPECTED readings in 400 s"
sleep 45
stop_jobs
CLEAN_RESTART=$(clean_topic_count)

echo "=== comparison ==="
python scripts/compare_runs.py --base mawsim_base --restart mawsim_restart --stations-csv mock/mock_stations.csv \
  --start 2021-12-15 --hours "$HOURS" --clean-base "$CLEAN_BASE" --clean-restart "$CLEAN_RESTART"

