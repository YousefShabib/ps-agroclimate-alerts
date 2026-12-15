# mawsim-streaming

Spark Structured Streaming (Q1-Q5) and MongoDB design for **Mawsim Stream** (An-Najah, Big Data, Fall 2026).
Owner: Ansam Jamal. It becomes the folder `streaming/` in the main repo `ps-agroclimate-alerts` (git subtree).

| Query | Job | Reads | Writes |
|---|---|---|---|
| Q1 clean | `mawsim_streaming.jobs.q1_clean` | `weather.hourly` (replay) / `weather.now` (live) | Mongo `readings_hourly`, Kafka `weather.clean.<stream>` |
| Q2 windows | `mawsim_streaming.jobs.q2_windows` | `weather.clean.<stream>` | Mongo `window_aggregates`, `alerts`; Kafka `alerts` |
| Q3 state | `mawsim_streaming.jobs.q3_state` | `weather.clean.<stream>` | Mongo `station_state`, `alerts`; Kafka `alerts` |
| Q4 governorates | `mawsim_streaming.jobs.q4_governorates` | `weather.clean.<stream>` | Mongo `governorate_windows` (HLL counts + CMS top-10) |
| Q5 forecast | `mawsim_streaming.jobs.q5_forecast` | `weather.forecast` | Mongo `alerts`, Kafka `alerts` |

All topic names, fields, `_id`s and thresholds come from the main repo's `contracts/` (never copied here).

## What each query does
- **Q1:** parses JSON, drops malformed rows, removes duplicates (Bloom filter), joins the stations table and corrects the temperature for elevation (`t2m_corr = t2m - 0.0065 * (elev_m - cell_elev_m)`).
- **Q2:** three event-time window queries with a 6 h watermark: `frost12h` (12 h sliding every 1 h), `heat1d` (local day, tumbling) and `rain24h` (24 h sliding every 1 h). It writes the windows and the alerts (`frost`, `severe_frost`, `heat`, `heavy_rain`).
- **Q3:** per-station state with `applyInPandasWithState`: consecutive dry days (`dry_spell` on day 10) and the sowing window (`sowing_window_open`).
- **Q4:** per governorate and local day, the number of active / alert stations (HyperLogLog, `approx_count_distinct`) and the top-10 stations (Count-Min Sketch).
- **Q5:** alerts from the 48 h forecast (`forecast_frost`, `forecast_severe_frost`, `forecast_heat`, `forecast_heavy_rain`) with `lead_h`.

## Setup (Python 3.11, Java 17; Windows users: WSL2/Ubuntu)
```bash
uv venv --python 3.11 .venv && source .venv/bin/activate
uv pip install -r requirements.txt
uv pip install -e .
# Beesan's package (Bloom filter, Count-Min Sketch). Without it Q1 and Q4 fall back to exact versions.
uv pip install -e ../mawsim-analytics          # or: ../ps-agroclimate-alerts/analytics

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64     # must be Java 17
export PYTHONPATH="$PWD"                                 # Spark workers must be able to import mawsim_streaming
export MAWSIM_CONTRACTS_DIR=../ps-agroclimate-alerts/contracts   # only needed if the main repo is not found automatically
```
Kafka, MongoDB and the topics come from the main repo clone next to this repo:
`cd ../ps-agroclimate-alerts && docker compose up -d && ./scripts/create_topics.sh`

The pinned `pandas==2.2.3`, `numpy==1.26.4` and `pyarrow==17.0.0` are needed because PySpark 3.5.10 does not work with pandas 3 / numpy 2 (see `DECISIONS.md`).

## Run
```bash
python scripts/create_indexes.py                  # once; idempotent
# without the real producer, use the mock data (20 stations in 3 fake governorates):
python mock/mock_producer.py --hours 48 --dup-rate 0.02 --late-rate 0.05
python -m mawsim_streaming.jobs.q1_clean --stream replay --stations-csv mock/mock_stations.csv
python -m mawsim_streaming.jobs.q2_windows --stream replay --watermark "6 hours"
python -m mawsim_streaming.jobs.q3_state --stream replay
python -m mawsim_streaming.jobs.q4_governorates --stream replay
python -m mawsim_streaming.jobs.q5_forecast
```
With the real producer, leave out `--stations-csv`: the main repo's `data/stations/stations.csv` is used.
Every job has `--help`; defaults come from the environment (`KAFKA_BOOTSTRAP`, `MONGO_URI`, `MONGO_DB`,
`SPARK_PACKAGES`, `CHECKPOINT_DIR`, `WATERMARK`). Stop a job with Ctrl+C or SIGTERM; it resumes from its checkpoint.

Check the result in MongoDB:
```bash
docker exec mawsim-mongo mongosh --quiet mawsim --eval 'db.readings_hourly.countDocuments()'
docker exec mawsim-mongo mongosh --quiet mawsim --eval 'db.alerts.aggregate([{$group:{_id:"$type",n:{$sum:1}}}]).toArray()'
```

## Tests
```bash
pytest tests -q        # 17 tests: Q3 state rules (9), Q5 forecast rules (7), Bloom dedup (1); no Kafka needed
```

## Checkpoint and restart test
```bash
./scripts/restart_test.sh       
```
It runs Q1+Q2 on the same mock data twice: uninterrupted, and killed with SIGTERM mid-way then restarted with the same
checkpoints. Result (`experiments/results/restart_test.txt`): 4800 readings, 0 missing, 0 extra, 10,500 windows and 5,601
alerts equal to the baseline.

## Files
- `mawsim_streaming/logic/`: the rules as plain functions (windows, state, forecast, governorates, lapse).
- `mawsim_streaming/jobs/`: the five Spark jobs. `sinks.py`, `io.py`, `metrics.py`, `dedup.py`: shared helpers.
- `scripts/`: `create_indexes.py`, `restart_test.sh`, `compare_runs.py`. `mock/`: fake stations and producer.
- `EXPLAIN.md` (how and why), `DECISIONS.md`, `STATUS.md`, `SOURCES.md`, `AI_USAGE.md`.

