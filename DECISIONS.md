# Decisions

## 2026-12-04 · Separate clean topics for replay and live
- **Context:** a Spark watermark is per query. Mixing 2001–2025 replay data with live data would drop all replay records as late.
- **Decision:** Q1 writes `weather.clean.replay` and `weather.clean.live`. Every streaming query runs once per stream.

## 2026-12-04 · Spark runs locally, Docker only for Kafka and MongoDB
- **Context:** simpler and more reliable on laptops.
- **Decision:** PySpark 3.5.10 in `local[*]` mode with Python 3.11 and Java 17. Kafka 3.9 (KRaft) and MongoDB 7 run in Docker.
