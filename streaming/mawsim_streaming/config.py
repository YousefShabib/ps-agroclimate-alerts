"""Environment and contract helpers shared by every job."""
import os
from functools import lru_cache
from pathlib import Path


from .contracts_path import contracts_dir, load_contracts

REPO_ROOT = Path(__file__).resolve().parents[1]


@lru_cache(maxsize=1)
def contracts():
    """(schemas module, thresholds dict). Loaded once."""
    return load_contracts()


@lru_cache(maxsize=1)
def thresholds() -> dict:
    """thresholds.yaml only (no PySpark import), handy for pure-Python logic and tests."""
    import yaml
    return yaml.safe_load((contracts_dir() / "thresholds.yaml").read_text())



def kafka_bootstrap() -> str:
    return os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")


def mongo_uri() -> str:
    return os.getenv("MONGO_URI", "mongodb://localhost:27017")


def mongo_db() -> str:
    return os.getenv("MONGO_DB", "mawsim")


def checkpoint_root() -> str:
    return os.getenv("CHECKPOINT_DIR", "./checkpoints")


def default_watermark() -> str:
    _, th = contracts()
    return os.getenv("WATERMARK") or th["watermark"]["default"]


def default_stations_csv() -> str:
    """Main repo's stations.csv if found, else the mock file shipped in this repo."""
    try:
        p = contracts_dir().parent / "data" / "stations" / "stations.csv"
        if p.exists():
            return str(p)
    except FileNotFoundError:
        pass

    return str(REPO_ROOT / "mock" / "mock_stations.csv")


def default_checkpoint(job: str, stream: str) -> str:
    return str(Path(checkpoint_root()) / f"{job}-{stream}")

