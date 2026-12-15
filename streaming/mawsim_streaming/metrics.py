"""pipeline_metrics: one document per micro-batch (StreamingQueryListener) + Q1 counters."""
from datetime import datetime, timezone
from .config import mongo_db, mongo_uri

_client = None



def _coll():
    global _client
    if _client is None:
        from pymongo import MongoClient
        _client = MongoClient(mongo_uri())
    return _client[mongo_db()]["pipeline_metrics"]


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def log_counters(component: str, run_id: str, batch_id: int, **fields):
    """Extra per-batch counters (e.g. malformed / duplicates dropped). Own component name, so it never
    mixes with the listener's progress documents."""
    try:
        _coll().update_one({"_id": f"{component}|{run_id}|{batch_id}"},
                           {"$set": {"component": component, "ts": now(), "batch_id": batch_id, **fields}},
                           upsert=True)
    except Exception as e:
        print(f"[metrics] counters not written: {e}")


def install(spark):
    """Registers the listener on this SparkSession. Name every query: .queryName(f"{job}-{stream}")."""
    from pyspark.sql.streaming import StreamingQueryListener

    class MetricsListener(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            try:
                p = event.progress
                dur = p.durationMs or {}
                state_rows, dropped = 0, 0
                for op in (p.stateOperators or []):
                    state_rows += getattr(op, "numRowsTotal", 0) or 0
                    dropped += getattr(op, "numRowsDroppedByWatermark", 0) or 0
                component = p.name or "query"
                doc = {"component": component, "ts": now(), "run_id": str(p.runId), "batch_id": int(p.batchId),
                       "num_input_rows": int(p.numInputRows or 0),
                       "input_rows_per_sec": float(p.inputRowsPerSecond or 0.0),
                       "processed_rows_per_sec": float(p.processedRowsPerSecond or 0.0),
                       "batch_duration_ms": int(dur.get("triggerExecution", 0) or 0),
                       "num_rows_dropped_by_watermark": int(dropped),
                       "state_rows": int(state_rows),
                       "watermark": (p.eventTime or {}).get("watermark")}
                _coll().update_one({"_id": f"{component}|{p.runId}|{p.batchId}"}, {"$set": doc}, upsert=True)
            except Exception as e:
                print(f"[metrics] progress not written: {e}")


        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            pass


    spark.streams.addListener(MetricsListener())

