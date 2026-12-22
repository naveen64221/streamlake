# StreamLake

[![CI](https://github.com/naveen64221/streamlake/actions/workflows/ci.yml/badge.svg)](https://github.com/naveen64221/streamlake/actions/workflows/ci.yml)
![Kafka](https://img.shields.io/badge/stream-Kafka-231F20)
![Spark](https://img.shields.io/badge/batch-Spark_4-E25A1C)
![dbt](https://img.shields.io/badge/models-dbt_+_DuckDB-FF694B)
![Airflow](https://img.shields.io/badge/orchestration-Airflow_3-017CEE)

**A streaming data pipeline for an online shop: live events go from Kafka into a bronze/silver/gold
data lake, and come out as tested business tables and a dashboard. The final numbers match the source
to the cent, even though the stream contains duplicates, late events and broken records on purpose.**

![StreamLake dashboard](docs/images/dashboard.png)

![Airflow: the pipeline runs every 5 minutes](docs/images/airflow.png)

## Try it live: demo control panel

At the bottom of the dashboard, three buttons push real events into Kafka:

| Button | What it sends | What you should see after the next pipeline run |
|---|---|---|
| 🛒 Run a flash sale | N buyers view, add to cart and buy one product | Orders +N, revenue up by N × price, the product climbs in Top products |
| 🔁 Send duplicate orders | N purchases, each delivered twice | Orders +N (not 2N), Duplicates removed +N |
| 💥 Send broken events | Truncated JSON, missing fields, bad timestamps | Quarantined +N, revenue and orders unchanged |

A test (`tests/test_demo.py`) runs these exact events through ingest and Spark and checks the promised effect.

## Pipeline

```
 shop events ──▶ Kafka ──▶ ingester ──▶ BRONZE  raw Parquet, partitioned by date/hour
 (20/second)     topic     at-least-once    │     unparseable messages ──▶ quarantine
                                            ▼
                                   Spark ──▶ SILVER  typed, validated, deduplicated, sessionized
                                            │     rule breakers ──▶ rejects (with reason)
                                            ▼
                               quality gate (stop if >5% of records are bad)
                                            ▼
                                     dbt ──▶ GOLD   orders, hourly revenue, funnel, top products
                                            │     22 data tests must pass
                                            ▼
                                       Streamlit dashboard

 Airflow runs Spark → quality gate → dbt every 5 minutes.
```

## Results

From `python -m streamlake.run_local --events 20000` (also run in CI on every push):

| Stage | Count |
|-------|-------|
| Messages sent | 20,000 |
| Bronze (parsed) / quarantined (unparseable) | 19,930 / 70 |
| Rejected by business rules (negative price, purchase without order id…) | 33 |
| Duplicates removed (same event delivered twice) | 196 |
| Clean events in silver / shopping sessions | 19,701 / 3,514 |
| dbt: 7 models and seeds, 22 data tests | all passed |
| **Gold orders and revenue vs what the generator really sent** | **1,032 / $130,095.91 vs 1,032 / $130,095.91 ✅** |

The generator keeps the ground truth for every order it actually sends, so the whole pipeline is
checked end to end: a lost, double-counted or corrupted order would show up as a mismatch.

## Design decisions

- **At-least-once in, exactly-once out.** The ingester commits Kafka offsets only after the Parquet
  file is on disk, so a crash can write a batch twice but never loses one. Spark then keeps the first
  copy of each `event_id`, so every order is counted once.
- **Quarantine vs reject.** Messages that cannot be parsed go to `quarantine/` with the raw text.
  Valid JSON that breaks a business rule goes to `silver/rejects/` with the reason. Nothing is
  dropped silently, and both counts are on the dashboard.
- **Atomic files.** Bronze files are written to a temp name and renamed, so Spark never reads half a file.
- **Late events land in the right hour.** Bronze is partitioned by event time, not arrival time, and
  sessions are built from event time.
- **Idempotent Spark job.** Silver is rebuilt from bronze each run, so re-running or backfilling is safe.
  Session ids are derived from the data (user + first event time), so they are stable across reruns.
- **Quality gate before publishing.** If too much data is bad, Airflow stops before dbt, and the
  dashboard keeps the last good numbers instead of showing wrong ones.
- **Gold as Parquet files.** dbt writes gold tables as Parquet (`external` materialization), so the
  dashboard reads them without ever locking the DuckDB file that dbt is writing.
- **Separate virtualenvs for Spark and dbt** inside the Airflow image, so their dependencies cannot
  break Airflow's.

## Data tests (dbt)

Uniqueness of `event_id` (proves deduplication), `order_id` and session ids; accepted event types;
every product exists in the catalog; no negative revenue; the funnel never widens
(purchased ≤ added to cart ≤ sessions); and hourly revenue adds up to the order-level total.

## Run it

**Docker** (Kafka, producer, ingester, Airflow, dashboard):

```bash
docker compose up -d --build        # first build takes a few minutes
```

- Dashboard: http://localhost:8501 (numbers grow as events stream in)
- Airflow: http://localhost:8080 → `streamlake_pipeline` runs every 5 minutes
- Stop: `docker compose down`

**Without Docker** (needs Python 3.12 and Java 17+):

```bash
pip install -r requirements-dev.txt
python -m streamlake.run_local --events 20000   # whole pipeline once, with reconciliation
streamlit run dashboard/app.py                  # dashboard on the result
pytest -q                                       # 13 tests, including end-to-end runs
```

## Lessons learned

- **Reconciliation finds bugs that other tests miss.** The first version of the generator counted an
  order as soon as it created it, even when the stream ended before that order was sent, so the
  "truth" was slightly too high. The end-to-end reconciliation exposed it; the truth is now recorded
  at send time.
- **A live demo found a bug the tests missed.** In live mode, the dashboard showed 98.7% conversion.
  The producer used only 300 shoppers at 20 events per second, so every shopper was active every
  ~15 seconds, never had a 30-minute break, and all their activity merged into one endless session
  that always ended in a purchase. Live mode now uses 20,000 shoppers. Lesson: synthetic data must
  look like real traffic, or correct code produces misleading numbers.
- **Funnels need an order.** The first dashboard sorted funnel stages alphabetically and showed only
  the last (partial) day; it now shows sessions → cart → purchase over the whole period.
- **Tool upgrades change APIs.** dbt cannot use `this` in project-level config, and DuckDB 2.0 removed
  `fetchone()` on relations; both broke the first run and are fixed.

## Limitations

- Spark runs in local mode inside the Airflow container, not on a cluster.
- Silver is fully rebuilt each run. Past a few million events, the job should process only new
  bronze partitions (incremental) and compact small files.
- The lake is a local folder. On AWS it would be S3 (with Glue or Iceberg tables); the paths are the
  only thing that changes.
- No schema registry: the event schema is enforced by the ingester and Spark rules.

## Project layout

```
streamlake/   events (generator), produce, ingest (bronze), spark_silver, quality, demo, run_local
dbt/          staging and mart models, product seed, data tests
airflow/dags/ the 5-minute pipeline DAG
dashboard/    Streamlit app
docker/       images for the apps and for Airflow + Spark + dbt
tests/        generator, ingest, Spark, demo scenarios and end-to-end tests
```
