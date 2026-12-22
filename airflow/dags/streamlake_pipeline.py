"""Every 5 minutes: Spark (bronze -> silver), quality gate, then dbt (silver -> gold).

The quality gate runs before dbt on purpose: if the new data is bad, the gold
tables and the dashboard keep showing the last good numbers instead of wrong ones.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PIPELINE_PY = "/opt/pipeline/bin/python"  # separate virtualenvs keep Spark and dbt
DBT = "/opt/dbt/bin/dbt"                  # dependencies apart from Airflow's own
PROJECT = "/opt/streamlake"
ENV = {"LAKE_DIR": "/data/lake", "WAREHOUSE_PATH": "/data/warehouse/streamlake.duckdb",
       "PYTHONPATH": PROJECT, "JAVA_HOME": "/usr/lib/jvm/default-java"}

with DAG(
    dag_id="streamlake_pipeline",
    description="Bronze -> silver (Spark) -> quality gate -> gold (dbt)",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,  # never let two runs overwrite silver at the same time
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["streamlake"],
) as dag:
    spark_silver = BashOperator(
        task_id="spark_bronze_to_silver",
        bash_command=f"{PIPELINE_PY} -m streamlake.spark_silver --lake /data/lake",
        env=ENV, append_env=True, cwd=PROJECT,
    )
    quality_gate = BashOperator(
        task_id="quality_gate",
        bash_command=f"{PIPELINE_PY} -m streamlake.quality --lake /data/lake",
        env=ENV, append_env=True, cwd=PROJECT,
    )
    dbt_build = BashOperator(
        task_id="dbt_build_gold",
        bash_command=f"mkdir -p /data/lake/gold /data/warehouse && {DBT} build --profiles-dir . --project-dir .",
        env=ENV, append_env=True, cwd=f"{PROJECT}/dbt",
    )

    spark_silver >> quality_gate >> dbt_build
