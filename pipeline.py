"""Process local JSON deliveries in argument order."""
import argparse
import json
from datetime import date, datetime
from pathlib import Path
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F


def session():
    jars = [Path(".jars", f"{name}.jar").resolve()
            for name in ("delta-spark_2.12", "delta-storage")]
    return (SparkSession.builder.master("local[2]").appName("Fitness")
            .config("spark.jars", ",".join(map(str, jars)))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def validate(payload):
    records = json.loads(payload)
    if not isinstance(records, list) or not records:
        raise ValueError("Expected a nonempty array")
    latest = {}
    for row in records:
        if not isinstance(row, dict) or set(row) != {
            "workout_id", "minutes", "workout_date", "updated_at"
        }:
            raise ValueError("Unexpected fields")
        key, minutes = row["workout_id"], row["minutes"]
        if not isinstance(key, str) or not key.strip() or key != key.strip():
            raise ValueError("Invalid workout ID")
        if type(minutes) is not int or not 1 <= minutes <= 1440:
            raise ValueError("Invalid duration")
        day = date.fromisoformat(row["workout_date"])
        version = datetime.fromisoformat(row["updated_at"])
        if day.isoformat() != row["workout_date"] or not row["updated_at"].endswith("Z"):
            raise ValueError("Expected ISO date and UTC timestamp")
        if key not in latest or version > latest[key][-1]:
            latest[key] = (key, day, minutes, version)
    return list(latest.values())


def ingest(spark, root, path):
    raw = root / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    payload = path.read_bytes()
    (raw / f"{uuid4()}.json").write_bytes(payload)
    rows = validate(payload)
    incoming = spark.createDataFrame(
        rows, "workout_id string, workout_date date, minutes int, updated_at timestamp"
    )
    silver = str(root / "workouts")
    if DeltaTable.isDeltaTable(spark, silver):
        (DeltaTable.forPath(spark, silver).alias("t")
         .merge(incoming.alias("s"), "s.workout_id = t.workout_id")
         .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
         .whenNotMatchedInsertAll().execute())
    else:
        incoming.write.format("delta").save(silver)

    workouts = spark.read.format("delta").load(silver)
    weekly = (workouts.groupBy(F.trunc("workout_date", "week").alias("week_start"))
              .agg(F.sum("minutes").alias("minutes")))
    gold = str(root / "weekly")
    weekly.write.format("delta").mode("overwrite").save(gold)
    return {str(r.week_start): r.minutes for r in spark.read.format("delta").load(gold).collect()}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("lake"))
    parser.add_argument("batches", type=Path, nargs="+")
    args = parser.parse_args(argv)
    spark = session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for path in args.batches:
            print(json.dumps(ingest(spark, args.root.resolve(), path), sort_keys=True), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
