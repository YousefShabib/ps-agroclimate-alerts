"""Kafka / MongoDB helpers. All Mongo writes are idempotent upserts on a deterministic _id."""
from pyspark.sql import DataFrame, functions as F

from .config import kafka_bootstrap, mongo_uri, mongo_db

ISO_FMT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def iso(col):
    """Timestamp column -> ISO-8601 UTC string with trailing Z (session time zone is UTC)."""
    return F.date_format(col, ISO_FMT)


def read_kafka(spark, topic: str, starting_offsets: str = "earliest", max_offsets: int = 20000):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap())
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("maxOffsetsPerTrigger", max_offsets)
            .option("failOnDataLoss", "false")
            .load())


def write_mongo(df: DataFrame, collection: str, operation: str = "replace", db: str = None):
    """df must contain an `_id` column. operation: 'replace' (default) or 'update' (field merge)."""
    w = (df.write.format("mongodb").mode("append")
         .option("connection.uri", mongo_uri())
         .option("database", db or mongo_db())
         .option("collection", collection)
         .option("operationType", operation)
         .option("idFieldList", "_id"))
    if operation == "update":
        w = w.option("upsertDocument", "true")
    w.save()


def write_kafka(df: DataFrame, topic: str, value_cols, key: str = "station_id"):
    (df.select(F.col(key).cast("string").alias("key"),
               F.to_json(F.struct(*[F.col(c) for c in value_cols])).alias("value"))
       .write.format("kafka")
       .option("kafka.bootstrap.servers", kafka_bootstrap())
       .option("topic", topic)
       .save())

