# SOURCES — mawsim-streaming
| What we used | Source (title, URL) | Where in our code / report |
|---|---|---|
| Structured Streaming guide (windows, watermark, output modes, foreachBatch) | https://spark.apache.org/docs/3.5.0/structured-streaming-programming-guide.html | jobs/q2_windows.py, EXPLAIN.md |
| applyInPandasWithState | https://spark.apache.org/docs/3.5.0/api/python/reference/pyspark.sql/api/pyspark.sql.GroupedData.applyInPandasWithState.html | jobs/q3_state.py |
| StreamingQueryListener | https://spark.apache.org/docs/3.5.0/api/python/reference/pyspark.ss/api/pyspark.sql.streaming.StreamingQueryListener.html | metrics.py |
| MongoDB Spark Connector 10.x write options (operationType, idFieldList) | https://www.mongodb.com/docs/spark-connector/v10.4/ | io.py |
| Kafka source/sink options for Spark | https://spark.apache.org/docs/3.5.0/structured-streaming-kafka-integration.html | io.py |
| Bloom filter, Count-Min Sketch, TopK (mawsim_pds) | Beesan's repo mawsim-analytics | dedup.py, jobs/q4_governorates.py |
| Thresholds, schemas, collection design | Mawsim-Stream-Team-Kit docs/04_CONTRACTS.md (team) | whole repo |
