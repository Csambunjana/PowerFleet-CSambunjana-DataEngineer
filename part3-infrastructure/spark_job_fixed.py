"""
spark_job_fixed.py - daily driver risk scoring, rewritten as one set-based query (Part 3, Q1b).

NOT RUN: pyspark is not installed on the machine used to prepare this. Syntax-checked only.

What changed vs. resources/spark_job.py (details and numbers in ANSWERS.md):
  1. No per-driver Python loop, no collect(), no chain of unions. Everything is groupBy/join, so Spark plans ONE job.
  2. Date filter applied at read time, columns pruned, and the 30-day window now has an upper bound (run_date).
  3. Events are reduced to ONE row per driver BEFORE the join. Each join key therefore appears once per side,
     which removes the skew (47x) and shrinks the shuffle from GBs to MBs.
  4. coalesce(1) removed. Adaptive Query Execution merges tiny partitions instead, so the write is parallel but not
     thousands of files.
  5. run_date is an argument (Airflow's {{ ds }}), not datetime.now(), so reruns and backfills are reproducible.
"""
import sys
from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TRIPS_PATH = "s3://fleet-data/trips/"
EVENTS_PATH = "s3://fleet-data/events/"
OUTPUT_PATH = "s3://fleet-data/risk_scores/date={run_date}/"
WINDOW_DAYS = 30

RISK_WEIGHTS = {
    "Overspeeding": 3.0,
    "Harsh Braking": 2.0,
    "Harsh Cornering": 1.0,
    "Harsh Acceleration": 1.0,
}


def window_bounds(run_date: str, window_days: int = WINDOW_DAYS):
    end = datetime.strptime(run_date, "%Y-%m-%d")
    return (end - timedelta(days=window_days)).strftime("%Y-%m-%d"), run_date


def compute_risk_scores(trips: DataFrame, events: DataFrame) -> DataFrame:
    """Pure DataFrame logic (inputs already windowed), so it can be unit-tested on tiny local DataFrames."""
    # Per-driver trip totals. Every driver with >= 1 trip in the window is "active", exactly as before.
    trip_stats = (
        trips.where(F.col("driver_id").isNotNull())
        .groupBy("driver_id")
        .agg(
            F.sum("trip_distance").alias("total_distance"),
            F.count(F.lit(1)).alias("trip_count"),
        )
    )

    # Original: sum(event_count * weight) per event_name. Equivalent: sum of the weight of every event.
    # Unknown event names get weight 0, as in the original (risk_weights.get(name, 0)).
    weight_by_name = F.create_map(*[F.lit(x) for kv in RISK_WEIGHTS.items() for x in kv])
    event_stats = (
        events.where(F.col("driver_id").isNotNull())
        .withColumn("weight", F.coalesce(weight_by_name[F.col("event_name")], F.lit(0.0)))
        .groupBy("driver_id")                       # map-side partial aggregation: only 1 row/driver/task is shuffled
        .agg(F.sum("weight").alias("risk_score"))
    )

    # Join two driver-level tables (one row per key on each side): no skew possible, and small enough for AQE to
    # turn into a broadcast join.
    return (
        trip_stats.join(event_stats, "driver_id", "left")
        .withColumn("risk_score", F.coalesce("risk_score", F.lit(0.0)))
        .withColumn("total_distance", F.coalesce("total_distance", F.lit(0.0)))
        .withColumn(
            "risk_score_per_1000km",
            F.when(F.col("total_distance") > 0, F.col("risk_score") / F.col("total_distance") * 1000).otherwise(F.lit(0.0)),
        )
        .select("driver_id", "risk_score", "risk_score_per_1000km", "trip_count", "total_distance")
    )


def run_risk_scoring(spark: SparkSession, run_date: str) -> None:
    start, end = window_bounds(run_date)

    # Filters and select are pushed into the Parquet scan. With data partitioned by trip_date / event_date
    # (see 1c) this also becomes partition pruning: 30 days read instead of all history.
    trips = (
        spark.read.parquet(TRIPS_PATH)
        .where((F.col("trip_date") >= start) & (F.col("trip_date") <= end))
        .select("driver_id", "trip_distance")
    )
    events = (
        spark.read.parquet(EVENTS_PATH)
        .where((F.col("event_date") >= start) & (F.col("event_date") <= end))
        .select("driver_id", "event_name")           # event_duration was only used for a sum nobody read
    )

    scores = compute_risk_scores(trips, events)

    out = OUTPUT_PATH.format(run_date=run_date)
    scores.write.mode("overwrite").parquet(out)      # overwrites only this run's folder: safe to rerun

    print(f"Risk scoring complete for {run_date}. Output: {out}")   # no extra count(): it would trigger a second scan


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("DriverRiskScoring")
        .config("spark.sql.adaptive.enabled", "true")                         # default on in Spark 3.2+, explicit for clarity
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")      # replaces coalesce(1)
        .config("spark.sql.adaptive.skewJoin.enabled", "true")                # safety net if a hot key appears at scale
        .getOrCreate()
    )


if __name__ == "__main__":
    # Airflow passes the logical date: spark-submit spark_job_fixed.py {{ ds }}
    if len(sys.argv) != 2:
        sys.exit("usage: spark_job_fixed.py YYYY-MM-DD")
    spark = build_spark()
    try:
        run_risk_scoring(spark, sys.argv[1])
    finally:
        spark.stop()
