"""End to end: generated events -> bronze -> Spark -> dbt (with all data tests) -> numbers match the truth."""

import duckdb

from streamlake import quality, spark_silver
from streamlake.events import EventGenerator
from streamlake.ingest import ingest_messages
from streamlake.run_local import dbt_build


def test_gold_matches_ground_truth(tmp_path, spark):
    lake = tmp_path / "lake"
    gen = EventGenerator(seed=99, dup_rate=0.03, late_rate=0.03, bad_rate=0.01)
    ingest_messages(gen.messages(6000), lake)
    metrics = spark_silver.run(lake, spark=spark)
    assert quality.check(metrics) == []
    assert metrics["duplicates_removed"] == gen.truth.duplicates
    assert metrics["silver_events"] == gen.truth.valid_events

    dbt_build(lake, tmp_path / "warehouse" / "test.duckdb")  # raises if any dbt test fails

    gold = (lake / "gold").as_posix()
    sql = f"select count(*), round(sum(revenue), 2) from '{gold}/fct_orders.parquet'"
    orders, revenue = duckdb.sql(sql).fetchall()[0]
    assert orders == gen.truth.orders
    assert abs(revenue - gen.truth.revenue) < 0.01


def test_quality_gate_blocks_bad_batches():
    assert quality.check({"bronze_rows": 1000, "quarantined": 10, "rejected": 10, "silver_events": 980}) == []
    problems = quality.check({"bronze_rows": 1000, "quarantined": 200, "rejected": 0, "silver_events": 800})
    assert problems and "bad" in problems[0]
    assert quality.check({"bronze_rows": 0, "quarantined": 0, "rejected": 0, "silver_events": 0})
