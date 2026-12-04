#!/usr/bin/env bash
# Creates every Kafka topic of the contract. Safe to run many times.
set -euo pipefail
create () {
  docker exec mawsim-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1
}
create weather.hourly   6
create weather.now      3
create weather.forecast 3
create rain.imerg       3
create weather.clean.replay 6
create weather.clean.live   3
create alerts           3
create control.replay   1
docker exec mawsim-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
