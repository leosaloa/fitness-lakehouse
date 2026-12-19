# Fitness Lakehouse

Retries can double-count workouts. Late corrections can also inflate the wrong week.
This local PySpark and Delta Lake pipeline keeps one version per workout.
The synthetic demo produced **50 → 50 → 60 → 60 minutes** for the week starting January 6, 2025.

```text
JSON → raw copies → validate → workouts (Delta MERGE) → weekly (Delta SUM)
```

| Delivery | Week of Jan 6 | Week of Jan 20 |
| --- | ---: | --- |
| Monday 30 min + Sunday 20 min | 50 | No row |
| Same batch again | 50 | No row |
| Jan 21 update to Monday's workout, 30 → 40 | 60 | No row |
| Same correction again | 60 | No row |

## Run from the project root

Use Linux, Python 3.12 with venv, Java 17 (JAVA_HOME), curl and sha256sum.
Setup downloads Python packages and checksum-verified Delta jars from Maven Central.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
sh setup.sh
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$(which python)"
python pipeline.py examples/start.json examples/start.json examples/fix.json examples/fix.json
python -m unittest -v
```

Each argument is one delivery. Each output line reads back the weekly table.
Use a fresh directory with `--root lake/another-run` to restart the demo.
Reusing the corrected lake yields 60 throughout.

## Data rules and checks

- Every delivery gets a separate byte-for-byte copy under `lake/raw`. An invalid record stops the batch before either table changes. Use the four fields in the examples and integer durations of 1–1440 minutes.
- Within a batch, keep the greatest UTC `updated_at` per `workout_id`. First occurrence wins ties. In `lake/workouts`, only strictly newer versions replace stored rows.
- Weeks run Monday through Sunday by `workout_date`. The update timestamp determines precedence only.
- Local tests cover duplicate rows, both retries, an older batch after correction, unique IDs, the missing arrival-week row, zero-minute rejection and raw retention.

## Limits

Single writer and small synthetic batches only. Validation runs in driver memory.
Each valid batch rebuilds all of `lake/weekly`. The two Delta commits are separate.
Replay the batch after an interrupted refresh to rebuild weekly totals.
