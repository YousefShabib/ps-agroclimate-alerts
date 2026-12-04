# Contracts: the interfaces between members

> **ملخص:** هاد الملف هو "الاتفاق" بين الثلاثة. كل واحد بيشتغل بريبو لحاله، فالاشي الوحيد اللي بيضمن إنه الشغل بيركب على بعض آخر شي هو إنه الكل يلتزم بهالأسماء والحقول بالحرف. ممنوع تغيّر أي اشي هون لحالك.

**Hard rule:** names, field names, types, units, `_id` formats and function signatures below are fixed. Nobody may **rename, remove or change the meaning of anything here**. Adding a new *optional* field to your own output is allowed if you record it in your `DECISIONS.md`. Any other change needs the agreement of all three members, is made only in this repo's `contracts/` and this file, and gets a dated entry in `DECISIONS.md`.

Machine-readable copies (single source of truth for code):
- `contracts/schemas.py`: Kafka topic names, Spark schemas for every message and table
- `contracts/thresholds.yaml`: every threshold, window length, watermark and constant

**This repo's `contracts/` is the only truth.**

---

## 1. How code finds the contracts
In every repo, add this helper at `<your_package>/contracts_path.py`, and load the schemas and thresholds through it. Never copy the files into your repo.
```python
import os, sys
from pathlib import Path

def contracts_dir() -> Path:
    """Finds contracts/: env var -> sibling clone of the main repo -> parent (when integrated)."""
    here = Path(__file__).resolve()
    candidates = []
    if os.getenv("MAWSIM_CONTRACTS_DIR"):
        candidates.append(Path(os.environ["MAWSIM_CONTRACTS_DIR"]))
    for parent in here.parents:
        candidates += [parent / "contracts", parent / "ps-agroclimate-alerts" / "contracts"]
    for c in candidates:
        if (c / "schemas.py").exists():
            return c
    raise FileNotFoundError("contracts/ not found: clone ps-agroclimate-alerts next to your repo or set MAWSIM_CONTRACTS_DIR")

def load_contracts():
    import importlib.util, yaml
    d = contracts_dir()
    spec = importlib.util.spec_from_file_location("mawsim_contracts", d / "schemas.py")
    schemas = importlib.util.module_from_spec(spec); spec.loader.exec_module(schemas)
    thresholds = yaml.safe_load((d / "thresholds.yaml").read_text())
    return schemas, thresholds
```
Laptop layout (everyone):
```
~/mawsim/
  ps-agroclimate-alerts/      # main repo (Yousef). Others: clone it read-only, `git pull` daily
  mawsim-streaming/   # Ansam's repo
  mawsim-analytics/   # Beesan's repo
```

## 2. Kafka
Broker `localhost:9092`, single node, no auth. Topics are created **only** by `scripts/create_topics.sh` (auto-create is disabled on purpose).

| Topic | Partitions | Writer | Readers | Value schema |
|---|---|---|---|---|
| `weather.hourly` | 6 | Yousef `replay_producer` | Q1 (replay) | `READING_SCHEMA` |
| `weather.now` | 3 | Yousef `live_producer` | Q1 (live) | `READING_SCHEMA` |
| `weather.forecast` | 3 | Yousef `forecast_producer` | Q5 | `FORECAST_SCHEMA` |
| `rain.imerg` | 3 | Yousef (optional) | Q1 (live) if built | `READING_SCHEMA` (only `precip` set) |
| `weather.clean.replay` | 6 | Q1 (Ansam) | Q2, Q3, Q4 | `CLEAN_SCHEMA` |
| `weather.clean.live` | 3 | Q1 (Ansam) | Q2, Q3, Q4 | `CLEAN_SCHEMA` |
| `alerts` | 3 | Q2, Q3, Q5 (Ansam) | Dashboard (optional) | `ALERT_SCHEMA` |
| `control.replay` | 1 | Dashboard (Yousef) | `replay_producer` | `CONTROL_SCHEMA` |

- **Key** = `station_id`, UTF-8. This keeps a station's records in order inside one partition.
- **Value** = one JSON object, UTF-8, no envelope.
- **Kafka timestamp:** the producer sets the record timestamp to the `ingest_ts` epoch milliseconds (default behaviour is fine).
- Timestamps inside JSON are ISO-8601 UTC strings with `Z`.

### Example `weather.hourly` value
```json
{"schema_version": 1, "event_id": "S0123|2021-12-20T03:00:00Z", "station_id": "S0123",
 "ts": "2021-12-20T03:00:00Z", "interval_h": 1.0, "t2m": 1.84, "rh2m": 87.5, "ws2m": 2.1,
 "precip": 0.0, "source": "power", "ingest_ts": "2026-12-05T10:00:00.123Z", "inject": null}
```
Rules:
- `t2m` is the **cell** value. Elevation correction happens only in Q1 (stream) and B1 (batch), with the same formula.
- Missing values (POWER −999) are sent as `null`. Never fill them in the producer.
- `inject` is for experiments only. Processing code must not read it.
- A duplicate has the **same `event_id`**.

### Example `weather.forecast` value
```json
{"schema_version": 1, "event_id": "S0123|2026-12-05T06:00:00Z|2026-12-06T03:00:00Z", "station_id": "S0123",
 "issued_ts": "2026-12-05T06:00:00Z", "ts": "2026-12-06T03:00:00Z", "lead_h": 21,
 "t2m": -0.7, "rh2m": 90.0, "ws2m": 1.2, "precip": 0.0, "source": "open-meteo-forecast",
 "ingest_ts": "2026-12-05T06:02:11.000Z"}
```

### Example `alerts` value
```json
{"schema_version": 1, "alert_id": "frost|replay|S0123|2021-12-19T22:00:00Z", "type": "frost",
 "severity": "warning", "station_id": "S0123", "gov_code": "PS0105", "stream": "replay",
 "window_start": "2021-12-19T22:00:00Z", "window_end": "2021-12-20T10:00:00Z",
 "value": 4.0, "threshold": 2.0, "unit": "h", "lead_h": null, "source_query": "Q2",
 "created_ts": "2026-12-05T10:00:07.000Z"}
```
`gov_code` is the OCHA COD-AB **admin-2** pcode (governorates are admin level 2 in the 2023 file): `PS0101` Jenin … `PS0150` Hebron (West Bank), `PS0255` North Gaza … `PS0275` Rafah (Gaza). The full list is in `data/stations/stations.csv`.

### Example `control.replay` value
```json
{"command": "set_rate", "rate": 5000, "to_ts": null, "issued_ts": "2026-12-05T10:01:00Z"}
```

## 3. Files (produced by Yousef, in the main repo)
| Path | Committed? | Content |
|---|---|---|
| `data/stations/stations.csv` | yes (~100 KB) | `STATION_SCHEMA` columns, one row per station, ~960 rows |
| `data/sample/power_hourly_sample.parquet` | yes (< 10 MB) | Cell-level hourly, Nov 2021 → Mar 2022 (a frost season) |
| `data/power/hourly/year=YYYY/part-*.parquet` | **no** (gitignored) | Cell-level hourly 2001–2025, `POWER_HOURLY_COLUMNS`, made by `scripts/download_power.py` |
| `data/derived/station_hourly/year=YYYY/` | **no** | Made by Beesan's B1 job |

Station ids are `S0001`…`S0960`, ordered north to south then west to east. **They never change once published.**

## 4. MongoDB, database `mawsim`
All `_id`s are deterministic strings. Writers use `replace` upserts on `_id` (except `governorate_windows`, which uses `update`), so re-running a batch never duplicates. Time fields are BSON dates (UTC).

| Collection | Writer | `_id` | Main fields | Indexes |
|---|---|---|---|---|
| `stations` | Yousef (`scripts/load_stations.py`) | `station_id` | all `STATION_SCHEMA` fields + `loc` (GeoJSON Point `[lon, lat]`) | `loc` 2dsphere, `gov_code` |
| `readings_hourly` | Q1 (Ansam) | `event_id` + `"|"` + `stream` | `CLEAN_SCHEMA` fields with `ts` as a date | `{station_id:1, ts:-1}`, `{gov_code:1, ts:-1}`, `{stream:1, ts:-1}` |
| `window_aggregates` | Q2 (Ansam) | `metric|stream|station_id|window_start` | `metric` (`frost12h`, `heat1d`, `rain24h`), `stream`, `station_id`, `gov_code`, `window_start`, `window_end`, `hours_below_0`, `hours_below_m2`, `t2m_min`, `hours_above_35`, `rain_mm`, `n_readings`, `updated_ts` | `{metric:1, stream:1, window_start:-1}`, `{station_id:1, window_start:-1}` |
| `alerts` | Q2, Q3, Q5 (Ansam) | `alert_id` | `ALERT_SCHEMA` fields, times as dates | `{stream:1, created_ts:-1}`, `{gov_code:1, window_start:-1}`, `{type:1}` |
| `station_state` | Q3 (Ansam) | `stream|station_id` | `season`, `dry_streak_days`, `last_day`, `rain_10d_mm`, `sowing_open_date`, `season_rain_mm`, `updated_ts` | `{gov_code:1}` |
| `governorate_windows` | Q4 (Ansam) + batch exact (Beesan). **Written with `operationType=update`** (field merge), never `replace` | `stream|gov_code|window_start` | `gov_code`, `stream`, `window_start`, `window_end`, `active_stations_hll`, `alert_stations_hll`, `rsd`, `n_readings`, `top10_cms` `[{station_id, event_type, est_count}]`; filled by batch: `active_stations_exact`, `alert_stations_exact`, `top10_exact` `[{station_id, event_type, count}]` | `{stream:1, window_start:-1}` |
| `pds_metrics` | Beesan | `structure|experiment|scale|param_tag|window_or_run` | `structure` (`bloom`/`cms`/`hll`), `experiment`, `scale` (1/10/100), `params` {}, `n_items`, `approx_value`, `exact_value`, `abs_error`, `rel_error`, `fpr_observed`, `mem_bytes_approx`, `mem_bytes_exact`, `time_ms_approx`, `time_ms_exact`, `run_ts` | `{structure:1, experiment:1}` |
| `season_vs_normal` | Beesan | `scope|scope_id|season|day_of_season` | `scope` (`gov`/`station`), `cum_rain_mm`, `p20`, `median`, `p80`, `below_p20` (bool) | `{scope:1, scope_id:1, season:1}` |
| `trends` | Beesan | `scope|scope_id|metric` | `metric` (`frost_hours`, `heat_hours`, `season_rain_mm`, `sowing_open_doy`, `longest_dry_spell`), `n_seasons`, `mk_s`, `mk_z`, `mk_p`, `sen_slope_per_decade`, `series` [{season, value}] | `{scope:1, metric:1}` |
| `pipeline_metrics` | Q1–Q5 (Ansam) + producers (Yousef) | `component|run_id|batch_id` | `component` (`Q1-replay`, `replay_producer`, …), `ts`, `num_input_rows`, `input_rows_per_sec`, `processed_rows_per_sec`, `batch_duration_ms`, `num_rows_dropped_by_watermark`, `state_rows`, `watermark`, `kafka_lag` (if known) | `{component:1, ts:-1}` |

Spark write pattern (verified):
```python
(df.write.format("mongodb").mode("append")
   .option("connection.uri", MONGO_URI).option("database", "mawsim").option("collection", NAME)
   .option("operationType", "replace").option("idFieldList", "_id").save())
```
Indexes are created once by `streaming/scripts/create_indexes.py` (Ansam) and `scripts/load_stations.py` (Yousef).

## 5. Probabilistic data structures: Python API (Beesan provides it, Ansam calls it)
Package `mawsim_pds`, at the root of Beesan's repo. Install it with `pip install -e ../mawsim-analytics`, or from git once pushed. The interface below is **frozen from Phase 0**. Beesan may improve the internals but never the signatures.
```python
class BloomFilter:
    @staticmethod
    def optimal_params(n: int, p: float) -> tuple[int, int]: ...      # -> (m_bits, k)
    @classmethod
    def for_capacity(cls, n: int, p: float, seed: int = 42) -> "BloomFilter": ...
    def add(self, key: str) -> None: ...
    def __contains__(self, key: str) -> bool: ...
    def check_and_add_many(self, keys: list[str]) -> list[bool]: ...  # True = seen before (drop); unseen are added
    def memory_bytes(self) -> int: ...
    def save(self, path: str) -> None: ...
    @classmethod
    def load(cls, path: str) -> "BloomFilter": ...

class CountMinSketch:
    @staticmethod
    def optimal_params(eps: float, delta: float) -> tuple[int, int]: ...  # -> (width, depth)
    @classmethod
    def for_error(cls, eps: float, delta: float, seed: int = 42) -> "CountMinSketch": ...
    def add(self, key: str, count: int = 1) -> None: ...
    def add_many(self, keys: list[str], counts: list[int] | None = None) -> None: ...
    def estimate(self, key: str) -> int: ...
    def merge(self, other: "CountMinSketch") -> None: ...
    def memory_bytes(self) -> int: ...

class TopK:                      # heavy hitters on top of a CMS
    def __init__(self, k: int, cms: CountMinSketch): ...
    def update(self, keys: list[str]) -> None: ...                    # adds to the CMS and keeps candidates
    def items(self) -> list[tuple[str, int]]: ...                     # [(key, est_count)] sorted desc, len <= k

def hll_precision_for_rsd(rsd: float) -> int: ...                     # Spark HLL++ precision p
def hll_memory_bytes(rsd: float) -> int: ...
```
The stub rule for Ansam until Beesan delivers: a class `ExactSetDedup` with the same `check_and_add_many` signature, backed by a Python `set`. Swapping it in is a one-line change.

## 6. PDS parameters and their justification (numbers used everywhere)
| Structure | Inputs | Formula | Result |
|---|---|---|---|
| Bloom | n = 210,000,000 (960 stations × ~219k hours), p = 0.01 | m = −n·ln p / (ln 2)² ; k = (m/n)·ln 2 | m ≈ 2.01·10⁹ bits ≈ **252 MB**, **k = 7** (9.59 bits/item). Exact Python set of 210 M ids ≈ 15–20 GB. |
| Bloom (one replay season) | n ≈ 960 × 3,624 h ≈ 3.5 M, p = 0.01 | same | ≈ 4.2 MB, k = 7 |
| Count-Min Sketch | ε = 0.001, δ = 0.01; keys `station|day|event_type` (~35 M possible over 25 y) | w = ⌈e/ε⌉ ; d = ⌈ln(1/δ)⌉ | **w = 2,719, d = 5**: 13,595 counters ≈ 54 KB (int32) or 109 KB (int64). Error ≤ ε·N with probability ≥ 1 − δ. |
| HyperLogLog (Spark HLL++) | rsd ∈ {0.01, 0.02, 0.05}; default **0.02** | p = ⌈2·log₂(1.106/rsd)⌉, registers = 2ᵖ (6 bits each) | rsd 0.05 → p 9 (~0.4 KB); **0.02 → p 12 (~3 KB)**; 0.01 → p 14 (~12 KB) |

Exact baselines:
- Bloom: Python `set`, and Spark `dropDuplicatesWithinWatermark("event_id")`
- CMS: exact `groupBy().count()` / `Counter`
- HLL: batch `countDistinct` (streaming does not support it)

## 7. Environment variables (same names in every repo; see `.env.example`)
`KAFKA_BOOTSTRAP`, `MONGO_URI`, `MONGO_DB`, `SPARK_PACKAGES`, `CHECKPOINT_DIR`, `WATERMARK`, `MAWSIM_CONTRACTS_DIR` (optional), `EARTHDATA_USERNAME` / `EARTHDATA_PASSWORD` (Yousef, optional, never committed).

## 8. Command-line conventions
Every runnable script uses `argparse`, has `--help`, and reads defaults from the environment. Examples of the agreed entry points:
```
python producers/replay_producer.py --start 2021-11-01 --end 2022-03-31 --rate 2000 --late-rate 0.05 --max-delay-h 6 --dup-rate 0.02
python -m mawsim_streaming.jobs.q1_clean --stream replay
python -m mawsim_streaming.jobs.q2_windows --stream replay --watermark "6 hours"
spark-submit / python analytics/batch/b4_trends.py --seasons 2001-02:2024-25
```
