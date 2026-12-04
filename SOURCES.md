# Sources

| What we used | Source | Where |
|---|---|---|
| Structured Streaming guide | https://spark.apache.org/docs/3.5.0/structured-streaming-programming-guide.html | streaming jobs |
| Kafka Docker image (KRaft) | https://hub.docker.com/r/apache/kafka | docker-compose.yml |
| MongoDB Spark Connector | https://www.mongodb.com/docs/spark-connector/current/ | Mongo sinks |
| NASA POWER hourly API | https://power.larc.nasa.gov/docs/services/api/temporal/hourly/ | data download |
| Open-Meteo API | https://open-meteo.com/en/docs | live and forecast producers |
| Palestine admin boundaries (COD-AB v01, 2023) | OCHA via HDX, https://data.humdata.org/dataset/cod-ab-pse | scripts/build_stations.py |
| SRTM 90 m elevation | OpenTopoData public API, https://www.opentopodata.org/datasets/srtm/ | scripts/build_stations.py |
| MERRA-2 grid (0.5° × 0.625°) behind POWER | https://gmao.gsfc.nasa.gov/reanalysis/MERRA-2/ | POWER cell ids |
