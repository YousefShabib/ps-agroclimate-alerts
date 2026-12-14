import os
import sys
from pathlib import Path
import yaml
from pyspark.sql import SparkSession


def find_contracts_dir() -> Path:
    """Locate contracts/ (CONTRACTS.md section 1): MAWSIM_CONTRACTS_DIR - folders
    (integrated as analytics/ in the main repo) - clone of ps-agroclimate-alerts."""
    here = Path(__file__).resolve()
    candidates = []
    if os.getenv("MAWSIM_CONTRACTS_DIR"):
        candidates.append(Path(os.environ["MAWSIM_CONTRACTS_DIR"]))
    for parent in here.parents:
        candidates += [parent / "contracts", parent / "ps-agroclimate-alerts" / "contracts"]
    for path in candidates:
        if (path / "schemas.py").exists():
            return path
    raise FileNotFoundError(
        "contracts/ not found: clone ps-agroclimate-alerts next to this repo or set MAWSIM_CONTRACTS_DIR"
    )


def get_repo_paths() -> dict:
    """Resolve paths to mawsim-analytics, ps-agroclimate-alerts, and local batch data."""
    contracts_dir = find_contracts_dir()
    main_repo = contracts_dir.parent
    analytics_repo = Path(__file__).resolve().parent.parent
    data_out = analytics_repo / "data_batch"
    data_out.mkdir(parents=True, exist_ok=True)

    full_power_dir = main_repo / "data" / "power" / "hourly"
    sample_power_file = main_repo / "data" / "sample" / "power_hourly_sample.parquet"

    return {
        "contracts_dir": contracts_dir,
        "main_repo": main_repo,
        "analytics_repo": analytics_repo,
        "stations_csv": main_repo / "data" / "stations" / "stations.csv",
        "full_power_dir": full_power_dir,
        "sample_power_file": sample_power_file,
        "data_out": data_out,
    }


def get_spark(app_name: str = "MawsimBatch") -> SparkSession:
    """Create a Windows-safe local SparkSession configured for UTC timestamps."""
    os.environ.pop("SPARK_HOME", None)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_station_schema_and_thresholds():
    """Load STATION_SCHEMA and thresholds dict directly from Yousef's contracts/."""
    contracts_dir = find_contracts_dir()
    if str(contracts_dir.parent) not in sys.path:
        sys.path.insert(0, str(contracts_dir.parent))

    from contracts.schemas import STATION_SCHEMA, POWER_HOURLY_COLUMNS
    with open(contracts_dir / "thresholds.yaml", "r", encoding="utf-8") as f:
        thresholds = yaml.safe_load(f)
    return STATION_SCHEMA, POWER_HOURLY_COLUMNS, thresholds

def upsert_to_mongo(collection_name: str, docs: list[dict], skip_mongo: bool = False) -> int:
    """Idempotently upsert documents into MongoDB (`mawsim.<collection_name>`) by `_id`."""
    if skip_mongo or not docs:
        return 0
    try:
        from pymongo import MongoClient, ReplaceOne
    except ImportError:
        print(f"[Mongo] pymongo not installed; skipped writing {len(docs)} docs to {collection_name}.")
        return 0

    mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    mongo_db = os.getenv("MONGO_DB", "mawsim")
    try:
        client = MongoClient(mongo_uri, serverSelectionTimeoutMS=2000)
        client.admin.command("ping")
        col = client[mongo_db][collection_name]
        ops = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs]
        res = col.bulk_write(ops, ordered=False)
        client.close()
        total = res.upserted_count + res.matched_count
        print(f"[Mongo] Upserted {total:,} docs into {mongo_db}.{collection_name}")
        return total
    except Exception as exc:
        print(f"[Mongo] Could not connect to {mongo_uri} ({exc}); saved local Parquet only.")
        return 0