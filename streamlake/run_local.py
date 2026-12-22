"""Run the whole pipeline once without Kafka or Airflow:
generate -> bronze -> Spark silver -> dbt gold -> quality gate -> reconcile.

  python -m streamlake.run_local --events 20000
"""

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

from . import quality, spark_silver
from .events import EventGenerator
from .ingest import ingest_messages

ROOT = Path(__file__).resolve().parent.parent


def dbt_build(lake: Path, warehouse: Path) -> None:
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    (lake / "gold").mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "LAKE_DIR": str(lake.resolve()), "WAREHOUSE_PATH": str(warehouse.resolve())}
    dbt = shutil.which("dbt") or "dbt"
    subprocess.run([dbt, "build", "--profiles-dir", ".", "--quiet"], cwd=ROOT / "dbt", env=env, check=True)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, default=20000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--lake", default="lake")
    p.add_argument("--warehouse", default="warehouse/streamlake.duckdb")
    a = p.parse_args()
    lake = Path(a.lake)
    if lake.exists():
        shutil.rmtree(lake)

    gen = EventGenerator(seed=a.seed)
    stats = ingest_messages(gen.messages(a.events), lake)
    print(f"1. bronze: {stats['written']} events written, {stats['quarantined']} quarantined, {stats['files']} files")
    metrics = spark_silver.run(lake)
    print(f"2. silver: {metrics['silver_events']} clean events, {metrics['duplicates_removed']} duplicates removed, "
          f"{metrics['rejected']} rejected, {metrics['sessions']} sessions")
    dbt_build(lake, Path(a.warehouse))
    print("3. gold:   dbt models built and all data tests passed")
    problems = quality.check(metrics)
    print("4. quality gate:", "passed" if not problems else "FAILED " + "; ".join(problems))

    orders_file = (lake / "gold" / "fct_orders.parquet").as_posix()
    orders, revenue = duckdb.sql(
        f"select count(*), round(sum(revenue), 2) from read_parquet('{orders_file}')"
    ).fetchall()[0]
    truth = gen.truth
    match = orders == truth.orders and abs(revenue - truth.revenue) < 0.01
    print(f"5. reconcile: pipeline {orders} orders / ${revenue:,.2f}  vs  "
          f"generated {truth.orders} / ${truth.revenue:,.2f}  -> {'MATCH' if match else 'MISMATCH'}")
    return 0 if match and not problems else 1


if __name__ == "__main__":
    sys.exit(main())
