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
Producer, streaming and dashboard commands will be added here as they land.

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
