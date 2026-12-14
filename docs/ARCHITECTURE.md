# Architecture

> **ملخص:** هون كل مرحلة من المصدر لحد لوحة التحكم، وكل streaming query شو بيقرأ، شو بيعمل، ووين بيكتب. الأسماء الدقيقة (topics وحقول وcollections) موجودة في `CONTRACTS.md`.

## 1. Pipeline
![Architecture](architecture.png)

The image is drawn by `python scripts/draw_architecture.py`. The same flow as mermaid:
```mermaid
flowchart LR
  subgraph Sources
    P[NASA POWER hourly\nParquet 2001-2025]
    OM[Open-Meteo current\n+ 48 h forecast]
    IM[GPM IMERG Early\noptional]
  end
  subgraph Producers [Python producers - Yousef]
    RP[replay_producer\nrate, late/dup injection]
    LP[live_producer]
    FP[forecast_producer]
  end
  subgraph Kafka
    T1[(weather.hourly)]
    T2[(weather.now)]
    T3[(weather.forecast)]
    T4[(weather.clean.replay)]
    T5[(weather.clean.live)]
    T6[(alerts)]
    T7[(control.replay)]
  end
  subgraph Spark Structured Streaming [Ansam]
    Q1[Q1 clean: parse, Bloom dedupe,\njoin stations, lapse correction]
    Q2[Q2 windows + watermark:\nfrost, heat, heavy rain]
    Q3[Q3 state per station:\ndry streak, sowing window]
    Q4[Q4 governorates:\nHLL + CMS top-10]
    Q5[Q5 forecast alerts]
  end
  subgraph Batch [Spark SQL batch - Beesan]
    B1[station expansion, climatology,\nseason vs normal, trends]
    B2[PDS exact-vs-approx,\nscale experiment]
  end
  M[(MongoDB mawsim)]
  D[Dashboard - Yousef]

  P --> RP --> T1
  OM --> LP --> T2
  OM --> FP --> T3
  IM -.-> LP
  T1 --> Q1 --> T4
  T2 --> Q1 --> T5
  T4 --> Q2 & Q3 & Q4
  T5 --> Q2 & Q3 & Q4
  T3 --> Q5
  Q2 & Q3 & Q5 --> T6
  Q1 & Q2 & Q3 & Q4 & Q5 --> M
  P --> B1 --> M
  M --> B2 --> M
  M --> D
  D --> T7 --> RP
```

## 2. Two independent streams: replay and live (important)
The replay stream carries event times from 2001–2025. The live stream carries event times from now. A Spark watermark is **per query**. If both streams were mixed in one windowed query, the live data would push the watermark to 2026 and **every replay record would be dropped as late**.

So **every streaming query runs as two instances**, one per stream:
- Same code, a parameter `--stream replay|live`.
- A separate checkpoint directory for each instance.
- Every output row carries `stream: "replay"|"live"`.

Q1 reads `weather.hourly` → writes `weather.clean.replay`. Q1 reads `weather.now` → writes `weather.clean.live`.

## 3. Streaming queries (owner: Ansam)
All queries:
- Use `spark.sql.session.timeZone=UTC`.
- Parse JSON with the schemas in `contracts/schemas.py`.
- Use event time `ts`.
- Write through `foreachBatch` with **deterministic `_id`s and `replace` upserts**, so a replayed micro-batch after a restart does not create duplicates (idempotent sink).
- Each has its own `checkpointLocation`.

| Query | Input | Logic | Output |
|---|---|---|---|
| **Q1 clean** | `weather.hourly` / `weather.now` | Parse JSON. Drop malformed rows and count them. **Bloom-filter dedupe** on `event_id` inside `foreachBatch` (driver-side filter from `mawsim_pds`; saved to disk every N batches and reloaded on start). **Stream-static join** with the `stations` table (CSV/Parquet). Compute `t2m_corr = t2m + lapse * (elev_m − cell_elev_m)`. | Kafka `weather.clean.replay` / `.live`; Mongo `readings_hourly` |
| **Q2 windows** (mandatory stateful) | `weather.clean.*` | `withWatermark("ts", WATERMARK)`. Frost: `window(ts,"12 hours","1 hour")`, sum of `interval_h` where `t2m_corr < 0`, plus `min(t2m_corr)`. Heat: `window(ts,"1 day","1 day","22 hours")`, hours where `t2m_corr > 35`. Heavy rain: `window(ts,"24 hours","1 hour")`, `sum(precip)`. Thresholds come from `thresholds.yaml`. Output mode `update`. | Mongo `window_aggregates`; alerts → Mongo `alerts` and Kafka `alerts` |
| **Q3 state** | `weather.clean.*` | `groupBy(station_id).applyInPandasWithState(...)` with `GroupStateTimeout.EventTimeTimeout`. Per station it keeps: the current local day's rain, the dry-day streak (wet months only), a 10-day rain buffer, the season label, and whether the sowing window is already open this season. | Mongo `station_state`; alerts `dry_spell`, `sowing_window_open` |
| **Q4 governorates** | `weather.clean.*` | Per governorate and local-day window: `approx_count_distinct(station_id, rsd)` (HLL) for reporting stations and for stations with ≥ 1 alert-hour. In `foreachBatch`, a **Count-Min Sketch** of keys `station_id|local_day|event_type` with top-10 candidates per governorate. | Mongo `governorate_windows`; Beesan's code adds exact values in batch → `pds_metrics` |
| **Q5 forecast** | `weather.forecast` | Applies the same rules to forecast hours (frost hours in the next 12 h, heat hours per local day, 24 h rain) per station per `issued_ts`. Keeps only the newest `issued_ts`. | Mongo `alerts` (`forecast_*`, with `lead_h`); Kafka `alerts` |

Metrics: every query's `lastProgress` is written to `pipeline_metrics` after each batch: rows, rates, batch duration, `numRowsDroppedByWatermark` and state rows. Use a `StreamingQueryListener` or poll `query.lastProgress`.

## 4. Batch jobs (owner: Beesan)
| Job | Input | Output |
|---|---|---|
| B0 clean | POWER cell-level Parquet | Validated Parquet: nulls for −999, range checks, duplicates removed |
| B1 station expansion | cells ⨝ stations | `data/derived/station_hourly/` Parquet (~210 M rows, partitioned by `year`), with `t2m_corr` |
| B2 daily/seasonal | station_hourly | Daily table, plus per-season metrics per station and governorate: frost hours, heat hours, season rain, sowing-open day, longest dry spell |
| B3 climatology and season vs normal | B2 | Mongo `season_vs_normal`: p20, median and p80 of cumulative rain by day-of-season for 2001-02 → 2024-25, plus the current season |
| B4 trends | B2 | Mongo `trends`: Mann-Kendall Z, p-value and Theil-Sen slope per decade, per governorate and metric |
| B5 PDS evaluation | streams/Parquet | Mongo `pds_metrics`; experiment CSVs and plots |
| B6 analytics notebook | Mongo + Parquet | `notebooks/analysis.ipynb` answering questions 1–6 |

## 5. Storage
MongoDB 7, database `mawsim`. The collection list, `_id` rules, fields and indexes are in `CONTRACTS.md` §4. Parquet under `data/` holds the raw and derived history (not committed, except samples).

## 6. Dashboard (owner: Yousef)
Streamlit with pydeck and Plotly. It reads MongoDB only. Pages:
1. Live map and alerts feed (replay or live toggle)
2. Governorates and top-10
3. Season vs normal
4. Trends
5. PDS panel: exact vs approximate
6. Pipeline health: rates, lag, dropped-by-watermark
7. Replay control (writes to `control.replay`)

## 7. Technology versions (pinned — do not change without a DECISIONS entry)
| Component | Version | Note |
|---|---|---|
| Python | **3.11** | PySpark 3.5 does not support 3.12+ well. Do not use the system Python 3.13. |
| Java | **17** (Zulu or Temurin) | Spark 3.5 fails on Java 21/23. Set `JAVA_HOME` to 17. |
| PySpark | **3.5.10** | `pip install pyspark==3.5.10` |
| Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` | via `spark.jars.packages` |
| Mongo connector | `org.mongodb.spark:mongo-spark-connector_2.12:10.4.1` | via `spark.jars.packages` |
| Kafka | `apache/kafka:3.9.0` (KRaft, single node, Docker) | `localhost:9092` |
| MongoDB | `mongo:7.0` (Docker) | `localhost:27017` |
| Python clients | `confluent-kafka`, `pymongo`, `pandas`, `pyarrow`, `pyyaml`, `numpy`, `mmh3`, `pytest` | |
| Dashboard | `streamlit`, `pydeck`, `plotly` | Yousef only |

**Verified on 4 Dec 2026** on Yousef's Mac: this exact combination ran Kafka → Spark (12 h sliding window and watermark) → MongoDB upsert successfully (`smoke/`).
