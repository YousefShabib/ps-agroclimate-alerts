# Status

| Task | Title | State |
|---|---|---|
| T02 | Main repo setup | done (merged) |
| T05 | Station grid: 969 stations, 16 governorates, 8 POWER cells, Mongo loader | done (`phase-1-mvp`) |
| T06 | NASA POWER hourly download + sample (Nov 2021 - Mar 2022) | done (`phase-1-mvp`) |
| T07 | Replay producer v1 (rate limited, contract-exact messages) | done (`phase-1-mvp`) |
| T12 | Integration I1 + progress-check rehearsal | partial: my side verified end to end on 7 Dec (replay → Kafka → Spark → MongoDB, contract parse 0 errors); demo script + backup plan in `docs/DEMO.md`. **Risk:** `mawsim-streaming` and `mawsim-analytics` not pushed yet, so no subtree yet |
