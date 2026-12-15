# Palestine Agro-Climate Alerts

[![CI](https://github.com/YousefShabib/ps-agroclimate-alerts/actions/workflows/ci.yml/badge.svg)](https://github.com/YousefShabib/ps-agroclimate-alerts/actions/workflows/ci.yml)

A streaming big data pipeline that turns NASA weather data into near-real-time agro-climate alerts for ~960 virtual stations across Palestine. It raises frost, heat, heavy-rain, dry-spell and sowing-window alerts, and adds season-vs-normal and 25-year trend analytics.

**Stack:** Kafka · Spark Structured Streaming · Spark SQL · Bloom filter / Count-Min Sketch / HyperLogLog · MongoDB · Streamlit

![Architecture: sources, producers, Kafka, Spark Structured Streaming, MongoDB, dashboard](docs/architecture.png)

Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) · Interfaces: [docs/CONTRACTS.md](docs/CONTRACTS.md) ·
the diagram is drawn by `python scripts/draw_architecture.py` (PNG + SVG in `docs/`).

## Components and owners
| Component | What it does | Where | Owner |
|---|---|---|---|
| Station grid | 969 virtual stations on a 2.5 km grid, 16 governorates, 8 NASA POWER cells | `scripts/build_stations.py`, `data/stations/` | Yousef |
| History download | NASA POWER hourly 2001 → 2026 to Parquet | `scripts/download_power.py` | Yousef |
| Producers | replay (rate limit, late/duplicate injection, control), live (15 min), forecast (60 min) | `producers/` | Yousef |
| Contracts | Kafka message schemas, MongoDB documents, alert thresholds | `contracts/`, `docs/CONTRACTS.md` | Yousef |
| Q1 clean | parse, Bloom dedup, stations join, lapse-rate correction | `streaming/` | Ansam |
| Q2 windows | event-time windows with a watermark: frost, heat, heavy rain | `streaming/` | Ansam |
| Q3 station state | dry spell and sowing window per station | `streaming/` | Ansam |
| Q4 governorates | HLL distinct stations, Count-Min top-10 | `streaming/` | Ansam |
| Q5 forecast alerts | same rules on the 48 h forecast | `streaming/` | Ansam |
| `mawsim_pds` | Bloom filter, Count-Min Sketch + Top-K, HLL sizing | `analytics/mawsim_pds/` | Beesan |
| Spark SQL batch | station expansion, seasons, season vs normal, trends, PDS evaluation | `analytics/` | Beesan |
| Dashboard | alerts map and feed, pipeline health, replay control | `dashboard/` | Yousef |
| Run script, CI | `run_all.sh` (+ `--smoke`), GitHub Actions | `scripts/`, `.github/` | Yousef |

## Quick start
Requirements: Docker (with Compose v2), Python 3.11 (not 3.12+: PySpark 3.5 and the pinned pandas/numpy), Java 17.

```bash
# a Python 3.11 environment in .venv/ (run_all.sh uses .venv/bin/python); pick ONE of:
conda create -y -p .venv python=3.11      # Anaconda / Miniconda
uv venv --python 3.11 .venv               # uv (downloads Python 3.11 if needed)
python3.11 -m venv .venv                  # if python3.11 is installed
source .venv/bin/activate                 # with conda: conda activate ./.venv
pip install -r requirements.txt

./scripts/run_all.sh --smoke         # ~4 min: whole pipeline on a 2-day replay, then checks MongoDB counts
./scripts/run_all.sh                 # full run: replay 16-19 Jan 2022 + dashboard on http://localhost:8501
```
`run_all.sh` starts, in order: Kafka + MongoDB (`docker compose up -d --wait`), the Kafka topics, the
969 stations in MongoDB, the Spark jobs Q1–Q4 for the replay stream (from `streaming/`), the replay
producer and the dashboard. Ctrl+C stops every process it started; Kafka and MongoDB keep running
(`docker compose down` stops them). Logs go to `logs/run_all/`. Options: `--start`, `--end`, `--rate`,
`--no-dashboard`, `--fresh`; `./scripts/run_all.sh --help` lists them.

**Replaying an older season after a newer one needs `--fresh`.** The Spark jobs keep their watermark in
`checkpoints/`: after a 2022 replay it sits in January 2022, so every 2007 reading would be dropped as
late. `--fresh` gives the jobs new checkpoints (`checkpoints/run-<time>/`) and makes them read only the
messages the producer sends from now on. The official replay:
```bash
./scripts/run_all.sh --fresh --start 2007-12-01 --end 2008-02-29 --rate 4000
```

`--smoke` passes when the producer sent every message and MongoDB has rows whose event time falls in
the replayed days (`scripts/smoke_check.py`). It runs Ansam's Q1–Q4 from `streaming/`; without that folder
it falls back to `smoke/smoke_stream.py` (Kafka → 12 h frost window → database `mawsim_smoke`).

Step by step, without the script:
```bash
docker compose up -d                 # Kafka (localhost:9092) + MongoDB (localhost:27017)
./scripts/create_topics.sh           # create the Kafka topics
python scripts/load_stations.py      # 969 stations -> MongoDB

# smoke test: Kafka -> Spark windowed query -> MongoDB
python smoke/smoke_producer.py
python smoke/smoke_stream.py
```

Tests run on every push and pull request (GitHub Actions, `.github/workflows/ci.yml`): Python 3.11 +
Java 17, `pytest` in `tests/`, `streaming/tests/` and `analytics/tests/`. No Kafka or MongoDB needed.
```bash
pytest -q tests
```
## Data and replay
```bash
python scripts/build_stations.py --plot        # 969 stations -> data/stations/stations.csv (committed)
python scripts/load_stations.py                # -> MongoDB `stations`
python scripts/download_power.py --sample      # one frost season -> data/sample/ (committed)
python scripts/download_power.py --years 2001-2026   # full hourly history (not committed, see below)

# replay history into Kafka at a controlled rate
python producers/replay_producer.py --start 2022-01-16 --end 2022-01-19 --rate 2000
python producers/replay_producer.py --parquet data/sample/power_hourly_sample.parquet \
    --start 2021-12-01 --end 2021-12-31 --rate 5000
```

## Producers
| Script | Topic | What |
|---|---|---|
| `producers/replay_producer.py` | `weather.hourly` | NASA POWER history, one message per station and hour, rate-limited |
| `producers/live_producer.py` | `weather.now` | Open-Meteo current conditions every 15 min (one request for all 8 cells) |
| `producers/forecast_producer.py` | `weather.forecast` | Open-Meteo 48 h hourly forecast every 60 min |

```bash
# replay with late and duplicate injection (experiments); ground truth -> runs/<run_id>.json
python producers/replay_producer.py --start 2021-11-01 --end 2022-03-31 --rate 5000 \
    --late-rate 0.05 --max-delay-h 6 --dup-rate 0.02 --seed 42

# live feeds (Ctrl+C to stop; --once for a single poll)
python producers/live_producer.py
python producers/forecast_producer.py
```
While the replay runs it listens to `control.replay`. The dashboard's **Pipeline health** page has buttons for this (pause / resume, set rate, jump to a day and hour), and shows when the producer confirms. From a shell:
```bash
echo '{"command":"set_rate","rate":5000,"to_ts":null,"issued_ts":"'$(date -u +%FT%TZ)'"}' | \
  docker exec -i mawsim-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic control.replay
```
Commands: `set_rate` (`rate`), `pause`, `resume`, `jump` (`to_ts`). Every producer writes a row to MongoDB `pipeline_metrics` (every 10 s for the replay, every poll for live/forecast).

## Dashboard
```bash
streamlit run dashboard/app.py                     # reads MongoDB `mawsim` (pipeline output)

# before the streaming jobs write real alerts: fill a separate dev database and point the dashboard at it
python dashboard/seed_dev_data.py                  # -> mawsim_dev (never touches mawsim)
MONGO_DB=mawsim_dev streamlit run dashboard/app.py
```
Open http://localhost:8501. It refreshes every 5 s. The stream (replay / live) is chosen in the sidebar.

| Page | Shows | MongoDB |
|---|---|---|
| Alerts | headline numbers, "my location" (browser GPS or a town list → nearest station, its latest alert, map zoomed on it), station map coloured by latest alert, latest 50 alerts, frost windows of one station | `alerts`, `window_aggregates`, `stations` |
| Governorates | stations with frost / heat / wet hours vs active stations per governorate and local day (HyperLogLog), stations with alert hours per day, top 10 stations of a governorate (Count-Min Sketch, exact counts beside it once the batch fills them); table view | `governorate_windows` |
| Pipeline health | replay control panel (pause / resume, rate, jump; confirmed from the producer's next report), status of every producer and Spark query (running / paused / no recent report), producer rate vs Q1 read rate, micro-batch duration, late rows dropped by the watermark, state size; table view of every row | `pipeline_metrics` |
| Season vs normal | rain so far as % of the normal median per governorate on any day of a season (dry = below the 20th percentile), and one governorate's cumulative curve inside its 20th-80th percentile band | `season_vs_normal` (batch B3) |
| Trends | Theil-Sen slope per decade for each governorate (significant if Mann-Kendall p < 0.05) for rainfall, frost hours, heat hours, longest dry spell, sowing-window opening; one governorate's seasons with its trend line | `trends` (batch B4) |
| Probabilistic structures | Bloom filter, Count-Min Sketch + Top-K and HyperLogLog at three parameter values and three data scales: measured error against the guarantee (p, ε·N, rsd), and memory against the exact structure | `pds_metrics` (batch B5) |

Season vs normal, Trends and Probabilistic structures need Beesan's batch first (`PYTHONPATH=analytics python -m batch.run_all`, see *Batch analytics*).
`seed_dev_data.py --metrics-only` refreshes 30 minutes of simulated `pipeline_metrics` (labelled as simulated on the page).

### Full NASA POWER history (2001 → latest)
Not in git. Two ways to get `data/power/hourly/`:

1. **Download it yourself** (208 requests, one per cell and year; resumable, files that exist are skipped):
   ```bash
   python scripts/download_power.py --years 2001-2026
   ```
2. **Unzip the prepared copy:** [`power_hourly_2001-2026.zip` on Google Drive](https://drive.google.com/file/d/143IJPHn5-Yihq22jvZMmi8y90OA3dkhv/view?usp=sharing) (27 MB, anyone with the link)
   ```bash
   mkdir -p data/power && unzip power_hourly_2001-2026.zip -d data/power   # -> data/power/hourly/year=YYYY/<cell_id>.parquet
   ```

| | Value |
|---|---|
| Period | 2001-01-01 01:00 → 2026-12-03 00:00 UTC (`ts` = end of hour) |
| Files | 208 Parquet = 26 years × 8 POWER cells |
| Rows | 1,817,664 cell-hours (≈ 220 M station-hours after B1 expansion to 969 stations) |
| Quality | 0 missing values, 0 duplicate hours, no gaps |
| Size | 33 MB Parquet, 27 MB zip |
| SHA-256 of the zip | `b49bcf23a98ea6e05c2dcc76b8d0cc2333617dfafdabead879183fa37b7e5f15` |

## Progress-check demo
Script, replay window (cold night 17–18 Jan 2022) and a backup plan: [docs/DEMO.md](docs/DEMO.md).

## Troubleshooting
| Symptom | Fix |
|---|---|
| `Java gateway process exited` | Spark 3.5 needs Java 17: `export JAVA_HOME=$(/usr/libexec/java_home -v 17)` |
| `run_all.sh`: `A local mongod listens on port 27017` | Same cause as the next row: stop the MongoDB installed on the laptop |
| Python/Spark write to MongoDB but `docker exec mawsim-mongo mongosh` shows nothing | Another MongoDB on the laptop holds `127.0.0.1:27017`. Check `lsof -nP -iTCP:27017 -sTCP:LISTEN`, stop it, re-run `load_stations.py` |

## Results (batch, 2001-2026)
Full numbers, tables and figures: [docs/RESULTS.md](docs/RESULTS.md), generated by `python scripts/results.py`.

- **Scale:** 1.8 M NASA POWER cell-hours expanded to **220 M station-hours** (969 stations); the whole batch B0-B5 runs in about 15 minutes on one laptop.
- **Frost:** 2007-08 had the most frost of 25 seasons. The cold wave of 12-17 Jan 2008 brought frost to 714 of 969 stations on 14 Jan. Recommended official replay: 1 Dec 2007 - 29 Feb 2008.
- **Drought:** 2024-25 is the driest season of the record. All 16 governorates ended below the dry 20th percentile, and the median governorate got 51 % of normal.
- **Trends (24 seasons):** heat hours above 35 °C rise significantly in 13 of 16 governorates (Jericho +95 h per decade). Rainfall rises in 10, falls in 1 (Jericho). Frost, dry spells and sowing dates show no significant trend.
- **Probabilistic structures:** every measured error is within its guarantee. The Bloom filter uses 91× less memory than an exact set.

## Repository layout
| Path | What |
|---|---|
| `contracts/` | Shared message schemas and alert thresholds |
| `scripts/` | Setup and data scripts |
| `producers/` | Replay, live and forecast producers |
| `dashboard/` | Streamlit dashboard |
| `smoke/` | Environment smoke test |
| `docs/` | Architecture and contracts |
| `streaming/` | Ansam's [mawsim-streaming](https://github.com/AnsamJamal1/mawsim-streaming) (git subtree): Spark Structured Streaming Q1–Q5 (`streaming/mawsim_streaming/jobs/`), MongoDB indexes (`streaming/scripts/create_indexes.py`), restart test, mock producer |
| `analytics/` | Beesan's [mawsim-analytics](https://github.com/Beesanjian10/mawsim-analytics) (git subtree): `mawsim_pds` (Bloom filter, Count-Min Sketch + Top-K, HyperLogLog sizing), Spark SQL batch B0–B5 (`analytics/batch/`), analysis notebook B6 (`analytics/notebooks/analysis.ipynb`) |

### Team folders (git subtree)
`streaming/` and `analytics/` are copies of the members' own repos, with their full commit history.
Edit them only in the member repos; pull their new commits into this repo with:
```bash
git subtree pull --prefix analytics https://github.com/Beesanjian10/mawsim-analytics.git main -m "I2: pull mawsim-analytics"
git subtree pull --prefix streaming https://github.com/AnsamJamal1/mawsim-streaming.git main -m "I2: pull mawsim-streaming"
```
`mawsim_pds` is importable with `pip install -e analytics` (or `PYTHONPATH=analytics`); the Spark jobs need
`PYTHONPATH=streaming:analytics` (`run_all.sh` sets it). Each job has `--help`, e.g.
`python -m mawsim_streaming.jobs.q5_forecast --help`; see `streaming/README.md`.

### Batch analytics (Beesan)
B0 clean NASA POWER → B1 expand to 969 stations (lapse-rate `t2m_corr`) → B2 daily and seasonal metrics →
B3 season vs normal (p20 / median / p80) → B4 trends (Mann-Kendall, Theil-Sen) → B5 PDS exact vs approximate.
Parquet goes to `analytics/data_batch/` (not committed); `season_vs_normal`, `trends` and `pds_metrics` go to MongoDB.
```bash
PYTHONPATH=analytics .venv/bin/python -m batch.run_all                 # full history (long: ~210 M station-hours)
./scripts/run_all.sh --smoke --batch                                     # sample file into mawsim_smoke, ~1 min
```

## Team
Yousef Shabib (lead: data, producers, dashboard, integration) · Ansam Jamal (streaming and storage) · Beesan Jian (probabilistic data structures and Spark SQL)

Big Data Engineering course project, An-Najah National University, Fall 2026.
