# DECISIONS — mawsim-streaming
Newest first. Only choices not already fixed by the team kit.

## Q1 saves the dedup filter on shutdown only outside a batch (T29)
- **Context:** if Q1 is stopped inside a batch, that batch is re-run after the restart. If the filter had already stored its ids, the re-run would treat all of them as duplicates and lose them.
- **Decision:** a `busy` flag; the filter is saved on shutdown only when `busy` is false (and every 20 batches).

## pandas / numpy / pyarrow pinned below 3 / 2
- **Context:** PySpark 3.5.10 (pinned by the kit) does not work with pandas 3 and numpy 2, which pip installs by default; `applyInPandasWithState` (Q3) needs a working pandas.
- **Decision:** `pandas==2.2.3`, `numpy==1.26.4`, `pyarrow==17.0.0`. Q1 and Q5 avoid pandas (they use `collect()`).
- **Affects:** only this repo.

## Q3 uses GroupStateTimeout.NoTimeout
- **Context:** `docs/03_ARCHITECTURE.md` mentions `EventTimeTimeout`; `tasks/ANSAM.md` says `NoTimeout`.
- **Decision:** follow the task file. A station's state must live for the whole season; a timeout would delete it.

## Q2 is three queries per stream
- Spark allows one streaming aggregation per query: `frost12h`, `heat1d`, `rain24h` each run as their own query with their own checkpoint (`<CHECKPOINT_DIR>/q2-<metric>-<stream>`), started by one process.

## Q1 dedup uses collect(), not toPandas()
- The event ids of a micro-batch (at most 20,000) are collected to the driver, checked with `check_and_add_many`, and the kept ids are joined back. `dropDuplicates(["event_id"])` first removes duplicates inside one batch. If `mawsim_pds` is not installed, an exact set is used (with a warning).

## pipeline_metrics: Q1 counters have their own component name
- The listener writes progress documents with `component = <query name>`. Q1 also logs malformed / dup_dropped counts per batch under `component = Q1-<stream>-counters` (an optional extra component) so the series for `Q1-<stream>` are not mixed. To tell Yousef.

## Q4: CMS top-10 is written with pymongo, not Spark
- `top10_cms` is an array of sub-documents merged into documents that the HLL query also writes. Bulk `UpdateOne({_id}, {$set: ...}, upsert=True)` never overwrites the HLL fields written by Spark. The sketch is pickled to `$CHECKPOINT_DIR/cms-<stream>.pkl` every 20 batches and on shutdown. Batches replayed after a crash can add to the sketch twice (limitation).

## Q5 span definitions
- `forecast_frost` / `forecast_heavy_rain`: `window_start` is the first cold (or wet) hour inside the first qualifying 12 h / 24 h span, so `lead_h` says when the event starts. `forecast_heat`: `window_start` is the local day start, `lead_h` is to the first hot hour. One alert per type per station, for the newest `issued_ts`.

## Q3 `last_day`
- `station_state.last_day` is the latest local day seen (the one still accumulating); `rain_10d_mm` is the sum of the last closed days inside a 10-day span.

