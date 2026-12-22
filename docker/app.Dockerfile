# Producer, ingester and dashboard.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY streamlake/ streamlake/
COPY dashboard/ dashboard/
COPY dbt/seeds/ dbt/seeds/
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
