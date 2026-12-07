# Palestine Agro-Climate Alerts

A streaming big data pipeline that turns NASA weather data into near-real-time agro-climate alerts for ~960 virtual stations across Palestine. It raises frost, heat, heavy-rain, dry-spell and sowing-window alerts, and adds season-vs-normal and 25-year trend analytics.

**Stack:** Kafka · Spark Structured Streaming · Spark SQL · Bloom filter / Count-Min Sketch / HyperLogLog · MongoDB · Streamlit

```
NASA POWER / Open-Meteo → Python producers → Kafka → Spark Structured Streaming → MongoDB → Dashboard
                                                       Spark SQL batch (history) ↗
```
Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) · Interfaces: [docs/CONTRACTS.md](docs/CONTRACTS.md)

## Quick start
Requirements: Docker, Python 3.11, Java 17.

```bash
docker compose up -d                 # Kafka (localhost:9092) + MongoDB (localhost:27017)
./scripts/create_topics.sh           # create the Kafka topics

python3.11 -m venv .venv && source .venv/bin/activate
pip install pyspark==3.5.10 confluent-kafka pymongo pandas pyarrow pyyaml

# smoke test: Kafka -> Spark windowed query -> MongoDB
python smoke/smoke_producer.py
python smoke/smoke_stream.py
```
## Data and replay
```bash
pip install -r requirements.txt
python scripts/build_stations.py --plot        # 969 stations -> data/stations/stations.csv (committed)
python scripts/load_stations.py                # -> MongoDB `stations`
python scripts/download_power.py --sample      # one frost season -> data/sample/ (committed)
python scripts/download_power.py --years 2001-2026   # full hourly history (not committed)

# replay history into Kafka at a controlled rate
python producers/replay_producer.py --start 2021-12-15 --end 2021-12-25 --rate 2000
python producers/replay_producer.py --parquet data/sample/power_hourly_sample.parquet \
    --start 2021-12-01 --end 2021-12-31 --rate 5000
```
Streaming and dashboard commands will be added here as they land.

## Progress-check demo
Script, replay window (cold night 17–18 Jan 2022) and a backup plan: [docs/DEMO.md](docs/DEMO.md).

## Troubleshooting
| Symptom | Fix |
|---|---|
| `Java gateway process exited` | Spark 3.5 needs Java 17: `export JAVA_HOME=$(/usr/libexec/java_home -v 17)` |
| Python/Spark write to MongoDB but `docker exec mawsim-mongo mongosh` shows nothing | Another MongoDB on the laptop holds `127.0.0.1:27017`. Check `lsof -nP -iTCP:27017 -sTCP:LISTEN`, stop it, re-run `load_stations.py` |

## Repository layout
| Path | What |
|---|---|
| `contracts/` | Shared message schemas and alert thresholds |
| `scripts/` | Setup and data scripts |
| `smoke/` | Environment smoke test |
| `docs/` | Architecture and contracts |
| `streaming/` | Spark Structured Streaming jobs (integrated later) |
| `analytics/` | Probabilistic data structures and Spark SQL batch jobs (integrated later) |

## Team
Yousef Shabib (lead: data, producers, dashboard, integration) · Ansam Jamal (streaming and storage) · Beesan Jian (probabilistic data structures and Spark SQL)

Big Data Engineering course project, An-Najah National University, Fall 2026.
