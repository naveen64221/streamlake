"""Spark: bronze -> silver.

1. Type the raw strings (timestamps, prices, quantities).
2. Reject rows that break business rules (unknown event type, negative price...).
3. Remove duplicates by event_id: at-least-once delivery means the same event
   can arrive twice; we keep the first one ingested.
4. Sessionize: a new session starts after 30 minutes of inactivity per user
   (window functions over each user's events in time order).

The job rebuilds silver from all of bronze, so re-running it is always safe
(idempotent). It also writes run metrics that the dashboard shows.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

SESSION_GAP_MINUTES = 30
VALID_TYPES = ["page_view", "add_to_cart", "purchase"]


def spark_session(app: str = "streamlake-silver") -> SparkSession:
    return (SparkSession.builder.appName(app).master(os.getenv("SPARK_MASTER", "local[2]"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.sources.partitionOverwriteMode", "static")
            .getOrCreate())


def typed(bronze: DataFrame) -> DataFrame:
    return (bronze
            .withColumn("event_ts", F.to_timestamp("event_time"))
            .withColumn("price", F.col("price").cast("double"))
            .withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("ingested_ts", F.to_timestamp("ingested_at")))


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid, rejected) with a reason on each rejected row."""
    reason = (F.when(F.col("event_ts").isNull(), "bad timestamp")
              .when(~F.col("event_type").isin(VALID_TYPES), "unknown event_type")
              .when(F.col("product_id").isNull(), "missing product_id")
              .when(F.col("price").isNull() | (F.col("price") < 0), "invalid price")
              .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid quantity")
              .when((F.col("event_type") == "purchase") & F.col("order_id").isNull(), "purchase without order_id"))
    df = df.withColumn("reject_reason", reason)
    valid = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    return valid, df.filter(F.col("reject_reason").isNotNull())


def deduplicate(df: DataFrame) -> DataFrame:
    first = Window.partitionBy("event_id").orderBy(F.col("ingested_ts").asc_nulls_last(), "kafka_offset")
    return df.withColumn("_rn", F.row_number().over(first)).filter("_rn = 1").drop("_rn")


def sessionize(df: DataFrame, gap_minutes: int = SESSION_GAP_MINUTES) -> DataFrame:
    by_user = Window.partitionBy("user_id").orderBy("event_ts", "event_id")
    prev = F.lag("event_ts").over(by_user)
    new_session = F.when(prev.isNull() | ((F.unix_timestamp("event_ts") - F.unix_timestamp(prev)) > gap_minutes * 60),
                         1).otherwise(0)
    df = df.withColumn("_new", new_session)
    df = df.withColumn("_seq", F.sum("_new").over(by_user.rowsBetween(Window.unboundedPreceding, 0)))
    start = F.min("event_ts").over(Window.partitionBy("user_id", "_seq"))
    # Stable id: the same events always get the same session id across reruns.
    return (df.withColumn("session_id", F.concat_ws("-", "user_id", F.date_format(start, "yyyyMMddHHmmss")))
              .drop("_new", "_seq"))


def sessions_table(events: DataFrame) -> DataFrame:
    return (events.groupBy("session_id", "user_id")
            .agg(F.min("event_ts").alias("session_start"), F.max("event_ts").alias("session_end"),
                 F.count("*").alias("events"),
                 F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
                 F.max(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("added_to_cart"),
                 F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchased"),
                 F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price") * F.col("quantity"))
                               .otherwise(0.0)), 2).alias("revenue"))
            .withColumn("duration_seconds", F.unix_timestamp("session_end") - F.unix_timestamp("session_start"))
            .withColumn("dt", F.to_date("session_start")))


def run(lake: str | Path, spark: SparkSession | None = None) -> dict:
    lake = Path(lake)
    bronze_path = lake / "bronze" / "events"
    if not bronze_path.exists():
        raise SystemExit(f"no bronze data at {bronze_path} yet")
    spark = spark or spark_session()
    bronze = spark.read.option("basePath", str(bronze_path)).parquet(str(bronze_path))
    bronze_rows = bronze.count()

    valid, rejected = split_valid(typed(bronze))
    valid_rows = valid.count()
    deduped = deduplicate(valid)
    events = (sessionize(deduped)
              .withColumn("dt", F.to_date("event_ts"))
              .select("event_id", "event_type", "event_ts", "user_id", "session_id", "product_id", "price",
                      "quantity", "order_id", "source", "ingested_ts", "dt"))
    events.cache()
    silver_rows = events.count()

    silver = lake / "silver"
    events.write.mode("overwrite").partitionBy("dt").parquet(str(silver / "events"))
    sessions_table(events).write.mode("overwrite").partitionBy("dt").parquet(str(silver / "sessions"))
    rejected.select("event_id", "event_type", "event_time", "price", "quantity", "reject_reason") \
        .write.mode("overwrite").parquet(str(silver / "rejects"))

    quarantined = 0
    if (lake / "quarantine").exists():
        quarantined = spark.read.parquet(str(lake / "quarantine")).count()
    metrics = {
        "run_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "bronze_rows": bronze_rows,
        "quarantined": quarantined,
        "rejected": bronze_rows - valid_rows,
        "duplicates_removed": valid_rows - silver_rows,
        "silver_events": silver_rows,
        "sessions": spark.read.parquet(str(silver / "sessions")).count(),
    }
    (lake / "metrics").mkdir(parents=True, exist_ok=True)
    (lake / "metrics" / "last_run.json").write_text(json.dumps(metrics, indent=2))
    events.unpersist()
    return metrics


def main() -> None:
    p = argparse.ArgumentParser(description="Spark job: bronze -> silver")
    p.add_argument("--lake", default=os.getenv("LAKE_DIR", "lake"))
    metrics = run(p.parse_args().lake)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
