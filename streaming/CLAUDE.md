# Instructions for AI coding assistants in this repository

**Repo:** `mawsim-streaming`
**Human owner:** `Ansam Jamal, 12323312`. You work **for this person only**.
**Task file:** `tasks/ANSAM.md (team kit: Mawsim-Stream-Team-Kit)`

## Context
This is part of **Mawsim Stream**, a 3-person university Big Data project (An-Najah, course 10672333, due Mon 14 Dec 2026). The project is split over three repos that are merged into the main repo `ps-agroclimate-alerts` with `git subtree`. The team kit (folder `Mawsim-Stream-Team-Kit`, also copied into the main repo under `docs/`) is the specification.

## Read before doing anything (in this order)
1. `docs/02_COURSE_REQUIREMENTS.md`: the grading rules. Every MUST item is mandatory.
2. `docs/04_CONTRACTS.md`, plus `contracts/schemas.py` and `contracts/thresholds.yaml` in the main repo: exact names, fields, `_id`s and APIs.
3. The owner's task file: what to build, in which order, and the "Done when" checks.
4. `docs/07_RULES_AND_BOUNDARIES.md`: what this owner may and may not touch.
5. This repo's `STATUS.md` and `DECISIONS.md`: where the work stands and what was decided.

## Hard rules (never break them, even if asked casually)
1. **Contracts are frozen.** Never rename, remove or change the type or meaning of any topic, field, collection, `_id` format, threshold or PDS function signature. Never copy the contract files into this repo; load them with `contracts_path.py`. If a change looks necessary, stop and tell the owner to follow `07_RULES_AND_BOUNDARIES.md` §4.
2. **Stay inside this repo.** Never edit other members' repos or the main repo (unless this *is* the main repo and the owner is Yousef). Never edit `streaming/` or `analytics/` inside the main repo.
3. **Pinned versions:** Python 3.11, Java 17, PySpark 3.5.10, `spark-sql-kafka-0-10_2.12:3.5.10`, `mongo-spark-connector_2.12:10.4.1`, Kafka 3.9 (Docker), MongoDB 7 (Docker). Do not upgrade or swap them.
4. **Spark streaming reads only from Kafka.** Never read the APIs or files directly in a streaming job.
5. **No hard-coded thresholds, hosts or paths.** Use `thresholds.yaml` and env vars (`KAFKA_BOOTSTRAP`, `MONGO_URI`, `MONGO_DB`, `SPARK_PACKAGES`, `CHECKPOINT_DIR`, `WATERMARK`).
6. **Idempotent Mongo writes:** `foreachBatch` + `replace` upsert on the contract `_id`. Use `update` for `governorate_windows`.
7. **Git identity:** never change `git config user.name/user.email`, and never commit as anyone else. Commits are graded per member. Commit message format: `T<id>: <what>`. Work on a branch named after the task. Never force-push or rewrite history.
8. **Never commit:**
   - secrets or `.env`
   - data larger than 10 MB, `data/power/`, `data/derived/`
   - `checkpoints/`, virtual environments, notebook checkpoints
9. **Cite and log:**
   - Any outside code, idea or dataset → add a line to `SOURCES.md`.
   - After each working session, add a line to `AI_USAGE.md`: date, tool, what you helped with, and what the human reviewed or changed.
10. **The human must be able to explain everything** (course rule). Keep the code simple, add docstrings, and update `EXPLAIN.md` with how and why for every finished task. Prefer clear code over clever code.
11. **Tests:** put logic in pure functions and test them with `pytest` on small batch DataFrames or pandas, without Kafka. Don't mark a task done without its "Done when" check passing.
12. **Ask instead of guessing** when the kit is silent on something that affects another member. For choices inside this repo only, pick the simplest option that keeps the contract and record it in `DECISIONS.md`.

## How to work a task
1. Read the task in the task file, including its "Done when".
2. `git checkout -b T<id>-<short-name>`
3. Implement in small steps. Run the code against local Kafka/Mongo (`docker compose up -d` in the main repo clone).
4. Add or extend tests. Run `pytest -q` and `black --line-length 100 .`
5. Update `STATUS.md` (task status), `EXPLAIN.md`, and `DECISIONS.md`, `SOURCES.md`, `AI_USAGE.md` if relevant.
6. Commit under the owner's identity. Push. Open a PR to `main` in this repo describing what was done and how it was tested. Merge it when the checks are green.
7. Remind the owner to post the daily standup by 22:00 (format in `07_RULES_AND_BOUNDARIES.md` §5).
