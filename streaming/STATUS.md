# STATUS — mawsim-streaming (Ansam Jamal)

| Task | Title | State | Branch / PR | Notes |
|---|---|---|---|---|
| T03 | Repo + environment + docs | done | T03-docs | environment, smoke test, README, EXPLAIN, DECISIONS, SOURCES, AI_USAGE |
| T08 | Mock producer + Q1 v1 | done | T08-q1-clean | 960 readings in Mongo and clean topic, 13 duplicates dropped |
| T09 | Q2 v1 frost window | done | T09-q2-windows | 3 window queries: 2660 window docs, 1351 frost alerts; rerun gives same counts |
| T19 | Q3 per-station state | done | T19-q3-state | 20 station_state docs; dry spell and sowing rules covered by 9 unit tests |
| T20 | Indexes and metrics | done | T20-indexes | 11 indexes (idempotent); metrics.py listener from T08 |
| T28 | Q5 forecast alerts | done | T28-q5-forecast | 7 unit tests; tested with a hand-made 48h forecast: forecast_frost lead_h 21, forecast_severe_frost lead_h 22 |
| T27 | Q4 governorates | done | T27-q4-governorates | 9 governorate-day docs; HLL counts and CMS top-10 merged in one doc (mawsim_pds, same top-10 as the exact count on the mock data) |
| T17 | Q1 final (Bloom dedup) | done | T17-bloom-test | Q1 uses mawsim_pds.BloomFilter (4M items, p=0.01, k=7); 10k-reading test: 0 duplicates pass, 0 unique lost; filter saved every 20 batches and on shutdown |
| T29 | Checkpoint and restart test | done | T29-restart-test | Q1+Q2 killed with SIGTERM at 1469 of 4800 readings and restarted with the same checkpoints: 0 missing, 0 duplicate documents, 10500 windows and 5601 alerts equal to the uninterrupted baseline (experiments/results/restart_test.txt) |
| T33 | Experiments (late data, throughput) | not started | | needs the real producer with --late-rate |
| T37 | Report sections 3b and 3d | not started | | |

## Daily standups (newest first)
```
[Ansam] 
Done today: repo skeleton (config, contracts loader, Spark and Kafka/Mongo helpers)
Next: Q1 clean and Q2 frost window end to end
Blocked by: -
```
