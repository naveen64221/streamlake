# Airflow + Java + Spark + dbt. Spark and dbt live in their own virtualenvs so
# their dependencies can never clash with Airflow's.
FROM apache/airflow:3.4.1-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && rm -rf /var/lib/apt/lists/*
RUN python -m venv /opt/pipeline && python -m venv /opt/dbt \
 && chown -R airflow:root /opt/pipeline /opt/dbt

USER airflow
COPY requirements-pipeline.txt /tmp/
RUN /opt/pipeline/bin/pip install --no-cache-dir -r /tmp/requirements-pipeline.txt \
 && /opt/dbt/bin/pip install --no-cache-dir dbt-duckdb==1.12.0
