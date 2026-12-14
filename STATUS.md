# Status

| Task | Title | State |
|---|---|---|
| T02 | Main repo setup | done (merged) |
| T05 | Station grid: 969 stations, 16 governorates, 8 POWER cells, Mongo loader | done (`phase-1-mvp`) |
| T06 | NASA POWER hourly download + sample (Nov 2021 - Mar 2022) | done (`phase-1-mvp`) |
| T07 | Replay producer v1 (rate limited, contract-exact messages) | done (`phase-1-mvp`) |
| T12 | Integration I1 + progress-check rehearsal | partial: my side verified end to end on 7 Dec (replay → Kafka → Spark → MongoDB, contract parse 0 errors); demo script + backup plan in `docs/DEMO.md`. **Risk:** `mawsim-streaming` and `mawsim-analytics` not pushed yet, so no subtree yet |
| T13 | Replay producer v2: `--dup-rate`, `--late-rate`/`--max-delay-h`, `--seed`; `control.replay` (set_rate, pause, resume, jump); `pipeline_metrics` every 10 s; ground truth in `runs/<run_id>.json` + `_injected.csv` | done (`phase-2-core`), tested live on 7 Dec |
| T14 | Live producer (Open-Meteo current → `weather.now`, 15 min) and forecast producer (48 h → `weather.forecast`, 60 min), one request for all 8 cells | done (`phase-2-core`), tested live on 7 Dec |
| T15 | Full POWER history 2001-01-01 → 2026-12-03: 208 files, 1,817,664 cell-hours, 0 nulls, 0 gaps; README section; zip 27 MB in `dist/` | done (`phase-2-core`), zip on Google Drive, linked in the README |
| T16 | Dashboard v1 (Streamlit): stream + governorate filters, station map coloured by latest alert, latest 50 alerts, frost-window chart, 5 s auto-refresh; `dashboard/seed_dev_data.py` fills `mawsim_dev` for testing | done (`phase-2-core`), checked in the browser on dev data |
| T25 | `scripts/run_all.sh` (+ `--smoke`, `scripts/smoke_check.py`), GitHub Actions CI, README quick start | partial (`phase-3-final`): script + CI done, smoke PASS on 8 Dec (46,512 msgs, 57,171 windows in range) with the fallback stream; switches to Q1–Q4 automatically once `streaming/` exists. Left: results summary in the README (T36); architecture image + owners table done 14 Dec |
| I2 | Integration: member repos as subtrees | partial (`I2-analytics-subtree`, 14 Dec): `analytics/` ← mawsim-analytics (Beesan, commit 8a9a564, `mawsim_pds`), her 4 tests pass in this repo; numbers match CONTRACTS §6 (Bloom 252 MB k=7, CMS 2719×5, HLL 3 KB, observed FPR 1.01 % at p=0.01). Left: Beesan's batch jobs (tonight), `streaming/` (Ansam) |
| T24 | Dashboard final | in progress (`T24-dashboard-final`): pages via `st.navigation`; **Pipeline health** done (component status, 4 KPIs, throughput / batch duration / watermark drops / state charts, table view, light + dark), checked in the browser on simulated `mawsim_dev` metrics; **replay control** done (pause/resume, set rate, jump limited to the run's range, confirmation from the next producer report), tested on 14 Dec against a real replay: all 4 commands applied. Left: governorates (Q4), season vs normal + trends (Beesan), PDS panel |
| T36 | Results, architecture diagram | partial (`T36-architecture`): `docs/architecture.png` + `.svg` drawn by `scripts/draw_architecture.py` (lanes by stage, owner colours, both streams, PDS + batch); README component/owner table. Left: official replay numbers (needs Q1–Q4), CI green (billing lock) |
