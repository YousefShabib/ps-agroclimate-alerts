# Sources

| What we used | Source | Where |
|---|---|---|
| Structured Streaming guide | https://spark.apache.org/docs/3.5.0/structured-streaming-programming-guide.html | streaming jobs |
| Kafka Docker image (KRaft) | https://hub.docker.com/r/apache/kafka | docker-compose.yml |
| MongoDB Spark Connector | https://www.mongodb.com/docs/spark-connector/current/ | Mongo sinks |
| NASA POWER hourly API | https://power.larc.nasa.gov/docs/services/api/temporal/hourly/ | data download |
| Open-Meteo forecast API (free, non-commercial, < 10,000 calls/day; we make ~120/day), CC BY 4.0 data | https://open-meteo.com/en/docs · https://open-meteo.com/en/terms | producers/live_producer.py, producers/forecast_producer.py |
| FAO-56 eq. 47, wind at 10 m → 2 m (factor 0.748) | Allen et al. 1998, FAO Irrigation and Drainage Paper 56, https://www.fao.org/4/x0490e/x0490e07.htm | producers/open_meteo.py |
| Token bucket rate limiting | https://en.wikipedia.org/wiki/Token_bucket | producers/replay_producer.py |
| Palestine admin boundaries (COD-AB v01, 2023) | OCHA via HDX, https://data.humdata.org/dataset/cod-ab-pse | scripts/build_stations.py |
| SRTM 90 m elevation | OpenTopoData public API, https://www.opentopodata.org/datasets/srtm/ | scripts/build_stations.py |
| MERRA-2 grid (0.5° × 0.625°) behind POWER | https://gmao.gsfc.nasa.gov/reanalysis/MERRA-2/ | POWER cell ids |
