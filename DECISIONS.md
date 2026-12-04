# Decisions

## 2026-12-04 · Separate clean topics for replay and live
- **Context:** a Spark watermark is per query. Mixing 2001–2025 replay data with live data would drop all replay records as late.
- **Decision:** Q1 writes `weather.clean.replay` and `weather.clean.live`. Every streaming query runs once per stream.

## 2026-12-04 · Spark runs locally, Docker only for Kafka and MongoDB
- **Context:** simpler and more reliable on laptops.
- **Decision:** PySpark 3.5.10 in `local[*]` mode with Python 3.11 and Java 17. Kafka 3.9 (KRaft) and MongoDB 7 run in Docker.

## 2026-12-04 · Station grid: 969 stations, governorates are admin-2
- **Context:** the OCHA COD-AB file (v01, 2023) has admin-1 = West Bank / Gaza Strip and admin-2 = the 16 governorates. It has no Arabic names.
- **Decision:** `gov_code` = `adm2_pcode`; Arabic names are mapped in `scripts/build_stations.py`. The 2.5 km grid gives 969 stations over 8 NASA POWER cells.

## 2026-12-04 · POWER timestamps are stored as the end of the hour
- **Context:** POWER hourly values are averages over an hour whose key (YYYYMMDDHH) is the start of that hour. The message contract says values describe the interval ending at `ts`.
- **Decision:** `download_power.py` stores `ts` = key + 1 h. The replay sends that `ts` unchanged.
