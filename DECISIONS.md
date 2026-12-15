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

## 2026-12-07 · Demo night is 17–18 Jan 2022, not Dec 2021
- **Context:** in the committed sample, December 2021 has no hour below 0 °C at POWER-cell level. The coldest night is 17–18 Jan 2022 (4 of 8 cells below 0 °C, min −2.67 °C).
- **Decision:** the progress-check demo replays `2022-01-16 → 2022-01-19`. The backup plan (if `streaming/` is not ready) uses `smoke/smoke_stream.py` on the same topic. See `docs/DEMO.md`.

## 2026-12-07 · Producer rows in `pipeline_metrics` carry extra optional fields
- **Context:** the contract lists the Spark progress fields. A producer has no batches or watermark, but the dashboard needs its rate, event time and injected counts.
- **Decision:** producer rows use the contract `_id` (`component|run_id|batch_id`), `component`, `ts`, `num_input_rows`, `input_rows_per_sec`, plus the optional fields `run_id`, `batch_id`, `sent`, `target_rate`, `event_ts`, `paused`, `injected {late, duplicate}`, `pending_injected` (replay) and `cells`, `issued_ts` (live/forecast). `batch_id` = the 10 s reporting interval (replay) or the poll number (live/forecast).

## 2026-12-07 · Replay injection ground truth and control rules
- **Context:** Ansam (Bloom dedup, watermark) and Beesan (FPR) must know exactly which messages were injected.
- **Decision:** a late message is the original sent later (same `event_id`, counted once); a duplicate is an extra copy (same `event_id`). Ground truth goes to `runs/<run_id>.json` (counts) and `runs/<run_id>_injected.csv` (`event_id, inject, delay_h_or_gap_msgs`). `--seed` makes a run reproducible. Control commands issued before the producer started are ignored, so an old command left in `control.replay` cannot change a new run.

## 2026-12-07 · Dashboard development database and map colours
- **Context:** the dashboard must be built before Q2 writes real alerts.
- **Decision:** `dashboard/seed_dev_data.py` writes contract-shaped documents (pandas version of Q2 on the sample) into `mawsim_dev` only; it refuses `mawsim`. The map uses 3 colour classes + grey (frost, heat, water-related, none), and marker size for severity, because a map is an "all pairs" palette where more than 3 hues are not colour-blind safe.

## 2026-12-08 · `run_all.sh` works before and after the team folders are integrated
- **Context:** T25 needs one script that starts everything, but `streaming/` (Q1–Q4) is not pulled in yet, and a smoke check must not pass on leftovers from older runs.
- **Decision:** `run_all.sh` starts the Spark jobs only if `streaming/mawsim_streaming/jobs/` exists; otherwise `--smoke` uses `smoke/smoke_stream.py`. `scripts/smoke_check.py` counts only documents whose event time falls in the replayed days (`readings_hourly.ts`, `window_start`), and checks the producer sent every message (`runs/<run_id>.json`). Alerts are a warning, not a failure, because a short replay may legitimately have none. CI runs `streaming/tests` and `analytics/tests` only when those folders exist, so it is green now and covers them after the subtree pull.

## 2026-12-14 · Member repos are integrated with `git subtree` without `--squash`
- **Context:** the course requires separate repos per member, and each member's commits must count for them.
- **Decision:** `git subtree add/pull --prefix analytics|streaming <repo> main` without `--squash`, so the members' commits keep their own author in the main repo history. Nobody edits `analytics/` or `streaming/` here; fixes go to the member repo and come back with `subtree pull`. CI installs each folder from its `requirements.txt` or `pyproject.toml` and runs its `tests/`. `mmh3` is added to the main `requirements.txt` because Q1 (Bloom dedup) imports `mawsim_pds`.

## 2026-12-14 · Pipeline health compares arrival rates, smooths noisy lines, follows the theme
- **Context:** Spark's `processedRowsPerSecond` is rows / batch duration, so it can be far above the arrival rate and says nothing about keeping up. Five per-batch series drawn raw are unreadable. The dashboard opens in dark mode when the OS is dark.
- **Decision:** "Q1 keeps up" compares Q1's `inputRowsPerSecond` with the producer's sent rate (within 10 %). Rate and duration lines show the rolling median of the last 6 reports, said under each chart; the table view keeps every raw row. Each component keeps one colour by role (producer, Q1…Q5) in both streams. Charts use the light or dark step of the same 7 categorical slots (validated: all checks pass in both modes) and the reserved status colours always come with an icon and a label.

## 2026-12-14 · Replay control in the dashboard
- **Context:** T24 asks for buttons that write `control.replay`. The dashboard must not claim a command worked just because Kafka accepted it.
- **Decision:** the panel sits on the Pipeline health page (replay stream only) and is enabled only while `replay_producer` reported in the last 60 s. A command counts as sent when Kafka acknowledges it, and as **confirmed** only when a later producer report shows its effect (paused flag, target rate; any later report for a jump). After 25 s without that it says so and suggests `--no-control` as the cause. The producer's metrics rows gain two optional fields, `replay_start` and `replay_end` (first and last event hour of the run), so the jump date picker is limited to the run's range.

## 2026-12-14 · Fixes to member code go to the member's repo, never into the subtree
- **Context:** Beesan's batch (`analytics/batch/`) could not find `contracts/` once it sat inside the main repo: its finder only looks for a sibling `ps-agroclimate-alerts` clone. A one-line edit inside `analytics/` would have made it work here.
- **Decision:** the fix (the CONTRACTS §1 finder: `MAWSIM_CONTRACTS_DIR`, then every parent folder, then a sibling clone) goes to Beesan as a patch; she commits it in mawsim-analytics and we `git subtree pull`. Until then `run_all.sh --batch` stops with her error and a pointer to the log. The batch is opt-in (`--batch`) because the full history run is ~210 M station-hours.
- **Why:** an edit made inside the subtree would conflict with her next commit to the same file and hide her authorship of the working version.

## 2026-12-14 · Season vs normal and trends pages
- **Context:** Beesan's batch writes cumulative-rain curves with 20th/50th/80th percentiles (`season_vs_normal`) and Mann-Kendall + Theil-Sen results (`trends`) per governorate.
- **Decision:** *Season vs normal* leads with one bar per governorate, "rain so far as % of the normal median" on a chosen day, with a dotted 100 % line. Bars below the 20th percentile take the reserved *serious* colour together with a "▼ dry" label. The detail chart is one governorate's cumulative line inside its 20th-80th band, with the median dashed and direct end labels instead of a legend. *Trends* shows the Theil-Sen slope per decade as bars around 0: significant (p < 0.05) solid, not significant light and hatched. The detail is the seasonal series with the trend line, solid only if significant. Every chart title states the finding, and both pages have a table view. A governorate whose normal median is still 0 mm (early September) gets no percentage instead of a division by zero.
- **Why:** the question a farmer or ministry asks is "how far behind normal are we, and where", which a sorted %-of-normal bar answers at a glance. Significance has to be visible next to the slope, or a noisy 24-season slope reads as a finding.

## 2026-12-14 · PDS page: guarantee against measurement, on log dot plots
- **Context:** B5 measures each probabilistic structure at three parameter values; errors span 0.06 %-5 % and memory 6 KB-52 MB.
- **Decision:** one dot plot per structure, with a hollow circle for what the parameter promises (Bloom p, Count-Min ε·N, HLL rsd) and a filled dot for what was measured, on a log axis. A memory dumbbell (probabilistic vs exact) sits below. Dots, not bars, because a bar on a log axis has no meaningful baseline. Count-Min's ε·N is a hard bound, so it is checked strictly. Bloom p and HLL rsd are expected values, so up to 10 % above counts as sampling noise: Bloom measured 5.05 % at p = 5 % on 10,000 probes. The page states plainly that HLL uses more memory than an exact set here, because there are only 969 distinct stations.
- **Why:** the question for the report is "do the structures keep their promise, and what does it save", and both answers must be honest, including where the exact method is cheaper.

## 2026-12-14 · Official replay season: winter 2007-08 (proposed)
- **Context:** the kit asks for the season with the most frost events, checked in batch first. 2021-22 was the working guess.
- **Decision (proposed, to confirm with the team):** replay 2007-12-01 → 2008-02-29. In the batch, 2007-08 has 5,373 frost station-days (≥ 2 h below 0 °C), 1.4× the next season and 1.9× 2021-22. It also has 2,403 severe-frost station-days, and frost at 714 of 969 stations on 14 Jan 2008. That is about 2.1 M messages, 18 min at 2,000 msg/s. The January 2022 nights stay as the short demo and backup.
- **Why:** the replay is the showcase of the streaming alerts; the strongest real cold wave in 25 years tests them best.

## 2026-12-15 · One pandas / numpy / pyarrow version for the whole repo
- **Context:** `streaming/` pins `pandas==2.2.3`, `numpy==1.26.4`, `pyarrow==17.0.0` because PySpark 3.5.10 does not work with pandas 3 / numpy 2 (Q3 uses `applyInPandasWithState`). The main `requirements.txt` allowed newer versions, so a fresh `.venv` got pandas 3.1 / numpy 2.4.
- **Decision:** the main `requirements.txt` uses the same pins, so `run_all.sh` runs Q1–Q4 in the same environment as the dashboard and the batch. Every test (main, `streaming/`, `analytics/`) passes with them.

## 2026-12-15 · Pipeline health matches one line per Spark query
- **Context:** Ansam names one query per window or structure (`Q2-frost12h-replay`, `Q2-heat1d-replay`, `Q2-rain24h-replay`, `Q4-hll-replay`, `Q4-cms-replay`, `Q5-forecast`); the page only matched `Q<n>-<stream>`, so Q2 and Q4 were missing.
- **Decision:** the page matches `Q<n>[-<name>]-<stream>` (not Q1's extra `Q1-<stream>-counters` rows). The colour stays per job; the 2nd and 3rd query of a job get a dashed and dotted line, so lines of one job stay apart without new hues.

## 2026-12-15 · `run_all.sh --fresh` for replaying an older season
- **Context:** Q2–Q4 keep their event-time watermark in the checkpoint, and every job reads Kafka from `earliest` on a new checkpoint. After the January 2022 smoke run, a 2007-08 replay on the same checkpoints (or on new ones reading the old 2022 messages first) drops every 2007 row as late.
- **Decision:** `--fresh` puts the checkpoints (and Q1's Bloom filter and Q4's sketch, which are saved there) in a new `checkpoints/run-<time>/` and starts each job with `--starting-offsets latest` (Ansam's option). The jobs subscribe before the producer starts (45 s warm-up), so no message of the run is missed. Kafka and MongoDB are not touched; nothing is deleted.

## 2026-12-15 · "My location" on the Alerts page: browser GPS plus a town list
The Alerts page answers "is there frost where I am?": the user's position goes to the nearest of the 969
stations (haversine, `dashboard/locate.py`), the map zooms on it and a card shows the distance and that
station's latest alert. Two ways in, because each one fails somewhere the other does not:
- **Browser GPS** (`streamlit-js-eval`, the browser Geolocation API): exact on a phone, but on a laptop it is
  Wi-Fi based (often ±1–5 km), it needs the user's permission and a secure page (`localhost` or HTTPS; a LAN
  address such as `http://192.168.x.x` is refused by the browser), and some browsers refuse it outright.
- **Town list** (26 towns, all 16 governorates, centres ±1 km): always works, offline too, so it is the one to
  use in the live demo. A test checks that each town's nearest station is within 2.5 km and in its governorate.
The position stays in the browser session; nothing is written to MongoDB.
