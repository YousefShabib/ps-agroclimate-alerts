"""ENVIRONMENT SMOKE TEST ONLY - not project code.
Kafka -> parse -> watermark -> 12 h sliding window (frost hours) -> MongoDB via foreachBatch upsert.
Run: python smoke/smoke_stream.py   (stops by itself after ~60 s)
Env: SMOKE_SECONDS (run time, default 60), SMOKE_CKPT (checkpoint dir, default /tmp/mawsim_smoke_ckpt).
"""
import os, sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from contracts.schemas import READING_SCHEMA, TOPIC_HOURLY  # noqa: E402

PKGS = os.getenv("SPARK_PACKAGES", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10,"
                 "org.mongodb.spark:mongo-spark-connector_2.12:10.4.1")
MONGO = os.getenv("MONGO_URI", "mongodb://localhost:27017")
spark = (SparkSession.builder.appName("smoke").master("local[*]")
         .config("spark.jars.packages", PKGS)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
       .option("subscribe", TOPIC_HOURLY).option("startingOffsets", "earliest").load())
r = (raw.select(F.from_json(F.col("value").cast("string"), READING_SCHEMA).alias("m")).select("m.*")
     .withColumn("ts", F.to_timestamp("ts")))
w = (r.withWatermark("ts", "6 hours")
     .groupBy(F.window("ts", "12 hours", "1 hour"), "station_id")
     .agg(F.sum(F.when(F.col("t2m") < 0, F.col("interval_h")).otherwise(0.0)).alias("hours_below_0"),
          F.min("t2m").alias("t2m_min"), F.count("*").alias("n")))

def sink(df, batch_id):
    out = (df.withColumn("_id", F.concat_ws("|", F.lit("frost12h"), "station_id",
                                            F.date_format("window.start", "yyyy-MM-dd'T'HH:mm:ss'Z'")))
             .withColumn("window_start", F.col("window.start")).withColumn("window_end", F.col("window.end"))
             .drop("window"))
    (out.write.format("mongodb").mode("append")
        .option("connection.uri", MONGO).option("database", "mawsim_smoke").option("collection", "windows")
        .option("operationType", "replace").option("idFieldList", "_id").save())
    print(f"batch {batch_id}: {out.count()} window rows upserted")

q = (w.writeStream.outputMode("update").foreachBatch(sink)
     .option("checkpointLocation", os.getenv("SMOKE_CKPT", "/tmp/mawsim_smoke_ckpt")).trigger(processingTime="5 seconds").start())
q.awaitTermination(int(os.getenv("SMOKE_SECONDS", "60")))
p = q.lastProgress or {}
print("last progress: input rows", p.get("numInputRows"), "| state ops", p.get("stateOperators"))
q.stop(); spark.stop()
