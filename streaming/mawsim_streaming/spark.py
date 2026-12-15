import os
from pyspark.sql import SparkSession


DEFAULT_PACKAGES = ("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10,"
                    "org.mongodb.spark:mongo-spark-connector_2.12:10.4.1")


def build_spark(app_name: str) -> SparkSession:
    spark = (SparkSession.builder.appName(app_name).master("local[*]")
             .config("spark.jars.packages", os.getenv("SPARK_PACKAGES", DEFAULT_PACKAGES))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "6")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


