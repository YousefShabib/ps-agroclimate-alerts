#!/usr/bin/env bash
# Runs the main repo's replay producer (real stations, NASA POWER sample) through Q1 and Q2 and prints the counts.
#   ./scripts/run_real_check.sh 2022-01-16 2022-01-19        (about 5-8 minutes)
# Writes to the MongoDB database mawsim_real and the checkpoints in ./checkpoints_real (not to the main database).
set -uo pipefail
cd "$(dirname "$0")/.."
START="${1:-2022-01-16}"; END="${2:-2022-01-19}"
MAIN="${MAIN_REPO:-$HOME/mawsim/ps-agroclimate-alerts}"
export PYTHONPATH="$PWD:${PYTHONPATH:-}"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export MAWSIM_CONTRACTS_DIR="$MAIN/contracts"
export MONGO_DB=mawsim_real CHECKPOINT_DIR=./checkpoints_real
SAMPLE="$MAIN/data/sample/power_hourly_sample.parquet"
[ -f "$SAMPLE" ] || { echo "missing $SAMPLE (run git pull in $MAIN)"; exit 1; }
KAFKA="docker exec mawsim-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
mkdir -p logs

mongo_count() { docker exec mawsim-mongo mongosh --quiet "$MONGO_DB" --eval "db.$1.countDocuments()" 2>/dev/null | tr -d '\r ' | tail -n 1; }
wait_stable() {   # $1 = collection, $2 = max seconds; done when the count did not change for 40 s
  local last=-1 same=0 c
  for i in $(seq 1 $(( $2 / 5 ))); do
    c=$(mongo_count "$1"); c=${c:-0}
    if [ "$c" = "$last" ] && [ "$c" -gt 0 ]; then same=$((same + 1)); else same=0; fi
    [ "$same" -ge 8 ] && return 0
    last=$c; sleep 5
  done
  return 1
}

echo "=== reset: topics, database $MONGO_DB, checkpoints ==="
rm -rf "$CHECKPOINT_DIR"
docker exec mawsim-mongo mongosh --quiet "$MONGO_DB" --eval 'db.dropDatabase()' >/dev/null
python scripts/create_indexes.py >/dev/null
for t in weather.hourly weather.clean.replay; do $KAFKA --delete --topic "$t" >/dev/null 2>&1; done
sleep 8
for t in weather.hourly weather.clean.replay; do
  for try in 1 2 3 4 5; do $KAFKA --create --topic "$t" --partitions 6 --replication-factor 1 >/dev/null 2>&1 && break; sleep 5; done
done

echo "=== producer: real stations, $START to $END ==="
( cd "$MAIN" && exec python producers/replay_producer.py --parquet data/sample/power_hourly_sample.parquet \
    --start "$START" --end "$END" --rate 3000 ) > logs/real_producer.log 2>&1 &
PROD=$!
python -m mawsim_streaming.jobs.q1_clean --stream replay --max-offsets 20000 > logs/real_q1.log 2>&1 &
Q1=$!
python -m mawsim_streaming.jobs.q2_windows --stream replay > logs/real_q2.log 2>&1 &
Q2=$!

echo "=== waiting for Q1 to finish (readings stop growing) ==="
wait_stable readings_hourly 900 || echo "WARNING: readings_hourly kept changing for 15 minutes"
echo "readings so far: $(mongo_count readings_hourly); letting Q2 catch up ..."
sleep 60
kill -TERM "$Q1" "$Q2" 2>/dev/null
for i in $(seq 1 40); do kill -0 "$Q1" 2>/dev/null || kill -0 "$Q2" 2>/dev/null || break; sleep 1; done
kill -KILL "$Q1" "$Q2" "$PROD" 2>/dev/null
tail -n 3 logs/real_producer.log

echo "=== result (database $MONGO_DB) ==="
docker exec mawsim-mongo mongosh --quiet "$MONGO_DB" --eval 'printjson({
  readings: db.readings_hourly.countDocuments(),
  stations: db.readings_hourly.distinct("station_id").length,
  windows: db.window_aggregates.aggregate([{$group:{_id:"$metric",n:{$sum:1}}}]).toArray(),
  alerts: db.alerts.aggregate([{$group:{_id:"$type",n:{$sum:1}}}]).toArray()})'
grep -h "^\[Q1-replay\]" logs/real_q1.log | tail -n 3
