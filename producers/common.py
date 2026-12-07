"""Helpers shared by all producers: contracts, time formatting, Kafka producer."""
from __future__ import annotations

import importlib.util
import os
from datetime import datetime, timezone
from pathlib import Path

import yaml
from confluent_kafka import Producer

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = Path(os.getenv("MAWSIM_CONTRACTS_DIR", ROOT / "contracts"))


def load_contracts():
    """Return (schemas module, thresholds dict) from contracts/."""
    spec = importlib.util.spec_from_file_location("mawsim_contracts", CONTRACTS / "schemas.py")
    schemas = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(schemas)
    thresholds = yaml.safe_load((CONTRACTS / "thresholds.yaml").read_text())
    return schemas, thresholds


def iso(ts: datetime) -> str:
    """UTC ISO-8601 with a trailing Z, seconds precision: 2021-12-20T03:00:00Z."""
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_ms(ts: datetime) -> str:
    """Same as iso() with milliseconds, used for ingest_ts."""
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


def now_iso_ms() -> str:
    return iso_ms(datetime.now(timezone.utc))


def mongo_db(uri: str | None = None, name: str | None = None):
    """The project database (env MONGO_URI / MONGO_DB, default mongodb://localhost:27017 / mawsim)."""
    from pymongo import MongoClient
    client = MongoClient(uri or os.getenv("MONGO_URI", "mongodb://localhost:27017"),
                         serverSelectionTimeoutMS=3000)
    return client[name or os.getenv("MONGO_DB", "mawsim")]


def metrics_sink(collection: str = "pipeline_metrics"):
    """Return f(doc) that upserts a pipeline_metrics row by _id, or None if MongoDB is unreachable.

    Producers must keep running when MongoDB is down, so write errors are logged, never raised.
    """
    import logging
    log = logging.getLogger("metrics")
    try:
        coll = mongo_db()[collection]
        coll.database.client.admin.command("ping")
    except Exception as e:  # noqa: BLE001 - any connection problem means "no metrics"
        log.warning("MongoDB not reachable, %s disabled: %s", collection, e)
        return None

    def write(doc: dict) -> None:
        try:
            coll.replace_one({"_id": doc["_id"]}, doc, upsert=True)
        except Exception as e:  # noqa: BLE001
            log.warning("could not write %s: %s", collection, e)
    return write


def make_producer(bootstrap: str | None = None) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap or os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        "linger.ms": 20,
        "batch.num.messages": 10000,
        "queue.buffering.max.messages": 500000,
        "compression.type": "lz4",
    })
