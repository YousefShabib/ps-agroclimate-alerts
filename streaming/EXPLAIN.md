# EXPLAIN — mawsim-streaming (Ansam)
Plain-language notes so that every team member can answer questions about this part.

## 1. What this repo does in the pipeline
Yousef's producers write hourly weather readings to Kafka. This repo reads them with Spark Structured Streaming,
cleans them, finds the frost / heat / rain / dry-spell events and stores everything in MongoDB (alerts also in Kafka).
Flow: `weather.hourly` -> **Q1** -> `weather.clean.replay` -> **Q2, Q3, Q4** -> MongoDB; `weather.forecast` -> **Q5** -> alerts.

## 2. How each part works
- **Event time vs processing time.** Every window uses `ts` (when the weather happened), not the arrival time. A replay of
  winter 2021 produces 2021 windows although it runs in 2026. A late row goes to the right window as long as the watermark allows it.
- **Q1 (stream-static join).** Parse JSON, drop malformed rows, remove duplicates, join the small static stations table
  (broadcast join: copied to every worker, no shuffle), then `t2m_corr = t2m + (-0.0065) * (elev_m - cell_elev_m)`.
  The weather grid cell is about 50 km wide, a station can be hundreds of metres higher, and temperature drops 6.5 C per km.
  Checked by hand: S0010 (831.3 m, cell 610 m): 4.24 C -> 2.80 C.
- **Dedup.** `foreachBatch` collects the `event_id`s of the batch and asks the Bloom filter whether each was seen.
  A false positive (1 %) would drop a real reading; a false negative cannot happen. Memory is fixed (about 4.8 MB, k = 7, for
  4 M readings). A duplicate that slips through after a crash is harmless: Mongo upserts on `event_id|stream`.
- **Q2 (windows + watermark).** `frost12h`: sliding 12 h window every 1 h (an overnight frost must not be cut by a window edge).
  `heat1d`: tumbling local day (UTC+2, so windows start at 22:00 UTC) because "3 hours above 35 in a day" is a per-day rule.
  `rain24h`: sliding 24 h every 1 h. Spark allows one aggregation per query, so these are three queries.
- **Watermark.** "Accept data up to N hours behind the newest event time seen." Older rows are dropped and counted in
  `numRowsDroppedByWatermark`; windows older than the watermark are final and their state is freed. 6 h is the default because the
  experiments inject delays of up to 6 h; 1 h raises alerts sooner but drops more.
- **Update vs append mode.** `update` emits a window every time it changes, so an alert can appear as soon as the 2nd frost hour
  arrives. `append` would wait until the watermark closes the window (12 h window + 6 h delay later). The price of `update`: the
  same alert can be emitted several times. `alert_id` is deterministic, so Mongo replaces instead of duplicating; the Kafka
  `alerts` topic is at-least-once.
- **foreachBatch and idempotent upserts.** Each micro-batch is handed to our function as a normal DataFrame. We write it to
  Mongo with `replace` on a deterministic `_id`, so re-running a batch after a crash gives the same documents.
- **Checkpoints.** Spark stores offsets and state in `CHECKPOINT_DIR/<job>-<stream>`. After a stop it resumes from the last
  committed batch: nothing missing and no double counting in the window state. Not saved by Spark: the Bloom filter and the
  Count-Min Sketch (we save them ourselves every 20 batches and on shutdown, and the Bloom filter only if Q1 is not inside a batch).
- **Q3 (applyInPandasWithState).** One state tuple per station: season, current local day and its rain, dry streak, last 10 days
  of rain, sowing date, season rain. A local day closes when a reading of a later day arrives. Dry day = less than 1 mm in Oct-Apr;
  the alert is emitted exactly when the streak reaches 10; sowing window = 25 mm inside 10 consecutive days after 1 Sep, once per
  season. The rules are plain Python (`logic/state.py`) and are tested without Spark.
- **Q4.** `approx_count_distinct` (HyperLogLog++) counts distinct stations per governorate-day in constant memory; an exact distinct
  count would have to remember every id, which streaming does not support. A Count-Min Sketch counts alert-hours per
  `gov|station|day|event` key in a fixed 2,719 x 5 table and a heap keeps the top 10. Beesan's batch job computes the exact values.
- **Q5.** Per micro-batch: keep the newest forecast per station, correct the temperature, apply the Q2 rules over the next 48 h,
  emit `forecast_*` alerts with `lead_h` (hours from `issued_ts` to the first hour of the event).
- **Why replay and live are separate queries.** Different topics, different starting offsets (earliest vs latest) and speeds; a slow
  replay must not delay live alerts. The code is shared and only `--stream` differs.

## 3. Design choices and alternatives
See `DECISIONS.md`.

## 4. Measured results
**Checkpoint / restart test** (`scripts/restart_test.sh`, output in `experiments/results/restart_test.txt`): Q1 and Q2 on 4,800 unique
readings (+97 injected duplicates), killed with SIGTERM at 1,469 readings and restarted with the same checkpoints.

| metric | uninterrupted | killed + restarted |
|---|---|---|
| readings in MongoDB | 4,800 | 4,800 |
| missing / extra readings | 0 / 0 | 0 / 0 |
| window documents | 10,500 | 10,500 |
| alerts | 5,601 | 5,601 |
| messages in `weather.clean.replay` | 4,800 | 4,800 |

The kill happened between micro-batches. A hard kill inside a batch can re-send that batch to Kafka (at-least-once); MongoDB
stays correct because of the upserts.

**Real-data check** (`scripts/run_real_check.sh`, output in `experiments/results/real_data_check.txt`): the main repo's replay
producer, the real stations file and the NASA POWER sample for 16-19 Jan 2022 (969 stations x 96 h = 93,024 readings, sent in 31 s
at 3,000 msg/s) through Q1 and Q2 into the database `mawsim_real`.

| metric | result |
|---|---|
| readings in MongoDB / stations | 93,024 / 969 |
| malformed rows / readings without a station | 0 / 0 |
| `frost12h` windows | 103,683 (969 x 107) |
| `rain24h` windows | 115,311 (969 x 119) |
| `heat1d` windows | 4,845 (969 x 5 local days) |
| alerts: `frost` / `severe_frost` / `heavy_rain` | 16,902 / 7,223 / 11,946 |

Every station has exactly the expected number of windows. The alert counts are counts of windows: the same event shows up in
consecutive sliding windows, and POWER has only a few grid cells, so many stations share the same weather.

**Not measured yet:** late-data experiment (watermark 1 h vs 6 h) and throughput at 1,000 / 5,000 / 20,000 events/s.

## 5. Likely exam questions
- Why a watermark? To bound the state and to decide when a window is final.
- Why can a Bloom filter give false positives but never false negatives?
- What happens to a frost alert if the replay is stopped and restarted?
- Why is an exact distinct count not available in streaming, and what does HLL give instead?
- Why sliding 12 h windows for frost but tumbling days for heat?
- Why does `update` mode need deterministic `alert_id`s?
