# Progress-check demo (T12)

Target: ≤ 5 min, data flowing Kafka → Spark → MongoDB, live.

## Which night to show
The coldest night in the committed sample (Nov 2021 – Mar 2022) is **17–18 Jan 2022**:
20 frost cell-hours on 18 Jan, 4 of 8 POWER cells below 0 °C, minimum −2.67 °C.
December 2021 has **no** hour below 0 °C at cell level, so a Dec 2021 replay shows no frost
(Q1's lapse-rate correction may add some at high stations, but don't rely on it).

Replay window for the demo: `--start 2022-01-16 --end 2022-01-19`
(4 days × 24 h × 969 stations = 93,024 messages, about 19 s at 5,000 msg/s, or 47 s at 2,000 msg/s).

## Before the demo (once, ~5 min before)
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)     # Spark 3.5 needs Java 17
lsof -nP -iTCP:27017 -sTCP:LISTEN                    # only Docker may listen here (see below)
docker compose up -d && docker compose ps            # both (healthy)
./scripts/create_topics.sh
python scripts/load_stations.py                      # 969 stations
```
Use a fresh checkpoint so the query reads the topic from the start:
`rm -rf /tmp/mawsim_smoke_ckpt` (backup plan) or the streaming checkpoints (plan A).

## Script
| Time | Show | Command |
|---|---|---|
| 0:00 | One slide: problem + pipeline diagram | — |
| 0:40 | Infrastructure and topics | `docker compose ps` · `docker exec mawsim-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` |
| 1:10 | Producer + messages arriving | `python producers/replay_producer.py --start 2022-01-16 --end 2022-01-19 --rate 2000` and in a second terminal `docker exec mawsim-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic weather.hourly --max-messages 5` |
| 1:50 | Spark: micro-batches, input rows/s, watermark | Plan A or plan B below |
| 2:50 | MongoDB: results growing, frost night of 17–18 Jan 2022 | queries below |
| 3:50 | What's next: PDS, governorates, dashboard | — |
| 4:30 | Questions | — |

### Plan A: the real streaming jobs (needs `streaming/` integrated)
```bash
python -m mawsim_streaming.jobs.q1_clean --stream replay &
python -m mawsim_streaming.jobs.q2_windows --stream replay &
```
```bash
docker exec -it mawsim-mongo mongosh mawsim --eval 'db.readings_hourly.countDocuments()'
docker exec -it mawsim-mongo mongosh mawsim --eval 'db.alerts.find().sort({created_ts:-1}).limit(5)'
```

### Plan B: backup if `streaming/` is not ready (tested on 7 Dec 2026)
`smoke/smoke_stream.py` is the same pattern: Kafka → `from_json` with the contract schema →
6 h watermark → 12 h sliding frost window → MongoDB upsert. It stops by itself after ~60 s.
```bash
python smoke/smoke_stream.py
docker exec -it mawsim-mongo mongosh mawsim_smoke --eval '
  print("windows:", db.windows.countDocuments(), "| with frost:", db.windows.countDocuments({hours_below_0:{$gt:0}}));
  db.windows.find({hours_below_0:{$gt:0}}).sort({hours_below_0:-1}).limit(5)'
```
Result on 7 Dec 2026: 137,598 window rows, 9,458 with frost, top windows `frost12h|S…|2022-01-17T18:00:00Z`
with 8 frost hours and t2m_min −2.67 °C.

Clean up after: `docker exec mawsim-mongo mongosh --quiet mawsim_smoke --eval 'db.dropDatabase()'` and `rm -rf /tmp/mawsim_smoke_ckpt`.

## Pitfall: a second MongoDB on port 27017
If a MongoDB installed on the laptop itself is running, it listens on `127.0.0.1:27017` and wins over
Docker. Python and Spark then write to it, while `docker exec mawsim-mongo mongosh` shows an empty
database. Check with `lsof -nP -iTCP:27017 -sTCP:LISTEN`: only `com.docker` may appear. Stop the
other one first (`kill -TERM <pid>` shuts mongod down cleanly), then re-run `load_stations.py`.

## Backup video
Record one good run of the whole script (screen + voice) and keep it on the laptop and on Drive,
in case the live demo fails in class.
