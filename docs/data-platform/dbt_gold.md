# dbt-spark for the gold layer

**Status:** done; runs in the Airflow DAG `dp2_silver_to_gold`, or by hand on the Spark Thrift Server; tests passed
27/27 on every DP2 run of the backfill.

dbt, a SQL build tool, builds the gold star schema on Spark: the incremental `fact_transaction`, with one row per
settled transaction and keys to `dim_customer`, `dim_card`, `dim_merchant` and `dim_date`. dbt orders the models by
their `ref()` calls, runs them, tests them and writes docs and lineage for DataHub. It runs in `dp2_silver_to_gold`,
the Airflow DAG (pipeline of tasks) for the second half of DP2 (data pipeline: bronze to silver and gold). Its five
tables match a hand-written PySpark build row for row, 7,879,773 fact rows included, and a daily run with one new
export date takes 158 s in Airflow on the SSD.

Code: [`pipelines/dbt/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/dbt) ·
[`pipelines/spark/build_gold_pyspark.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_gold_pyspark.py)
(the PySpark baseline)

![dbt docs: lineage of fact_transaction built from silver.stg_transactions, dim_card and dim_customer (SCD2); sources in green](../images/dbt_docs_lineage.png)

## The dbt project

The models are SQL files in `pipelines/dbt/models/`. Each `ref()` is a dependency, so the dimensions build before the
fact. By hand, dbt runs on the Spark Thrift Server of the compose profile `dbt` (target `local`); in Airflow it opens
its own Spark session (target `session`).

dbt is the DP2 gold pipeline in [architecture.md](../architecture.md#layer-1-the-data-platform-top-band), and
[schema_design.md](schema_design.md) explains the star schema it builds. It reads `silver.stg_transactions`,
`silver.stg_customers`, `bronze.raw_cards`, `bronze.raw_accounts` and `bronze.raw_merchants`, and writes the five
gold tables as Delta under `s3a://lakehouse/gold`. Gold feeds DP3's features ([spark_jobs.md](spark_jobs.md)) and
analysts' Trino queries. Silver's dedup, `mergeSchema` (DP1) and the merchant join skew benchmark need DataFrame
code, so they stay in PySpark ([spark_optimization.md](../performance/spark_optimization.md#merchant-join-skew)).

| Where | What |
|---|---|
| [`pipelines/dbt/models/gold/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/dbt/models/gold) | 5 models; `fact_transaction` is `incremental` with `merge` on `transaction_id` |
| [`pipelines/dbt/models/gold/schema.yml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/schema.yml) | 19 generic tests (unique, not_null, relationships) and descriptions |
| [`pipelines/dbt/tests/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/dbt/tests) | 3 singular tests: one current version per customer, no overlapping versions, fact reconciles with silver |
| [`pipelines/dbt/profiles.yml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/profiles.yml) | `local`: Spark Thrift Server (by hand); `session`: dbt's own Spark session (Airflow) |
| [`pipelines/airflow/dags/dp2_silver_to_gold.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_silver_to_gold.py) | the `dbt_build` and `dbt_docs` tasks |

`dim_customer` is SCD2 (slowly changing dimension type 2): it starts a new version, with valid-from and valid-to
dates, only when a tracked attribute changes ([spark_jobs.md, SCD2](spark_jobs.md#scd2-golddim_customer)). It is a
model, not a dbt `snapshot`, because a snapshot records changes only from its first run and the source holds every
version since 2024. The model takes a lag over a hash of the tracked attributes. The city is compared after
normalization, so the 2025 province renaming does not count as a move
([`pipelines/dbt/models/gold/dim_customer.sql`
L4-L22](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/dim_customer.sql#L4-L22)).

The fact MERGEs only new export dates on `transaction_id`
([`pipelines/dbt/models/gold/fact_transaction.sql`
L4-L17](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/fact_transaction.sql#L4-L17)):

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='transaction_id',
    partition_by=['txn_month'],
) }}

with txn as (
    select * from {{ source('silver', 'stg_transactions') }}
    where status = 'settled'
    {% if is_incremental() %}
      and export_date > (select max(export_date) from {{ this }})
    {% endif %}
)
```

## Same tables as hand-written PySpark

dbt-spark produces exactly the rows hand-written PySpark produces.
[`build_gold_pyspark.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_gold_pyspark.py)
builds the same five tables by hand (the course's way) into `gold_pyspark`, runs the same 22 checks and compares
both results row by row with `EXCEPT ALL`
([build_gold_pyspark.py L113-L120](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_gold_pyspark.py#L113-L120)):

```python
def compare_with_dbt(spark: SparkSession) -> None:
    """Row-for-row comparison with the tables dbt built in `gold` (both directions of EXCEPT ALL)."""
    for name in ["dim_customer", "dim_card", "dim_merchant", "dim_date", "fact_transaction"]:
        mine, dbt = spark.table(f"{DB}.{name}"), spark.table(f"gold.{name}")
        cols = [c for c in dbt.columns if c in mine.columns]
        only_mine, only_dbt = mine.select(cols).exceptAll(dbt.select(cols)).count(), dbt.select(cols).exceptAll(mine.select(cols)).count()
        print(f"{name}: {mine.count():,} rows here, {dbt.count():,} in dbt gold, {len(cols)} columns compared, "
              f"only here {only_mine}, only in dbt {only_dbt}")
```

| Table | Rows (PySpark) | Rows (dbt) | Columns compared | Only in PySpark | Only in dbt |
|---|---:|---:|---:|---:|---:|
| `dim_customer` | 144,167 | 144,167 | 12 | 0 | 0 |
| `dim_card` | 130,120 | 130,120 | 10 | 0 | 0 |
| `dim_merchant` | 5,200 | 5,200 | 6 | 0 | 0 |
| `dim_date` | 1,019 | 1,019 | 8 | 0 | 0 |
| `fact_transaction` | 7,879,773 | 7,879,773 | 16 | 0 | 0 |

## What it costs to write and run

dbt needs about as much code as PySpark and less plumbing, but it runs slower. Both ran a full build of the five
tables with the same data and Spark resources (2 cores, 1 GB executor):

| | PySpark by hand | dbt-spark |
|---|---|---|
| Transformation code | 61 lines of Python | 95 lines of SQL (5 files) |
| Tests | 28 lines of assertions for 22 checks | 19 declared in `schema.yml` + 14 lines of SQL for the 3 singular tests |
| Build order | written by hand | derived from `ref()` |
| Incremental fact | not done (full rebuild) | `materialized='incremental'` and one `is_incremental()` filter |
| Docs + lineage graph | none | `dbt docs generate`, also ingested by DataHub |
| A failing test | stops at the first failed assert | reports every test, skips only what is downstream |
| Full build + tests | 258 s (171 s build + 87 s checks) | 477 s for `dbt build --full-refresh`, including the session start |
| Daily run | full rebuild every day | 405 s with nothing new; 158 s in Airflow for one new export date (on the SSD) |

dbt is slower because it runs one query at a time (threads 1 in the session target,
[`profiles.yml`
L17-L22](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/profiles.yml#L17-L22)),
rebuilds the four dimension tables every run and starts its own session. The PySpark job computes everything in one
session.

### Adding one more dimension

Adding a `dim_terminal`, with one row per POS (point-of-sale) or ATM terminal, takes these steps:

| Step | PySpark | dbt |
|---|---|---|
| Transformation | new function, listed before the fact | `dim_terminal.sql` (a `SELECT`) |
| Write + register | reuse `save()` | nothing |
| Key tests | 3 assertions | 3 lines in `schema.yml` |
| Docs / lineage | none | in `dbt docs` and DataHub |

## Tests that stop bad data

`dbt build` runs each model's tests right after it and skips everything downstream of a failure. A failing dbt test
fails the Airflow task, so `publish_gold` does not run and the features are not built
([`dp2_silver_to_gold.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_silver_to_gold.py),
[airflow.md](airflow.md)). Every DP2 run of the backfill passed 27/27 (5 models, 22 tests). dbt's report lists each
failing test with the query that failed.

## Lineage graph

`dbt docs generate` (task `dbt_docs`) writes the manifest and catalog and draws the lineage graph (top image)
from `ref()` and `source()` alone, with sources in green. The same manifest feeds [DataHub](datahub.md) through the
`datahub_metadata` DAG
([`pipelines/airflow/dags/datahub_recipes/dbt.yml`
L4-L11](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/datahub_recipes/dbt.yml#L4-L11)),
so SQL, column docs and test results sit next to the Great Expectations assertions. DataHub shows the 22 dbt tests
as 27 assertions, because a test on two tables counts once per table ([datahub.md](datahub.md#what-datahub-holds)).

## Run it

Bring up the `batch` profile and build silver first ([spark_jobs.md](spark_jobs.md)). Then run these from the repo
root:

```bash
docker compose -f infra/docker-compose.yaml --profile dbt up -d spark-thrift
.venv/Scripts/dbt build --project-dir pipelines/dbt --profiles-dir pipelines/dbt           # models + tests; --full-refresh rebuilds the fact
.venv/Scripts/dbt docs generate --project-dir pipelines/dbt --profiles-dir pipelines/dbt   # docs site + manifest for DataHub
# the PySpark baseline and the row-by-row comparison with dbt's tables
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit \
    --conf spark.cores.max=2 --conf spark.executor.memory=1g /opt/jobs/build_gold_pyspark.py
```

## Gotchas

- `dim_date` and the incremental filter fail on the Thrift Server with
  `ClassCastException: java.time.LocalDate cannot be cast to java.sql.Date`, because Delta answers `min/max` of a date
  column from file statistics as `java.sql.Date`. Fix: `spark.databricks.delta.optimizeMetadataQuery.enabled=false`
  on the Thrift Server
  ([`infra/docker-compose.yaml`
  L287-L290](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L287-L290)).
- Docker's DNS failed with the Thrift Server up next to DataHub (`Unable to execute HTTP request: seaweedfs`). Its
  1 GB driver and 1 GB executor pushed the 8 GB Docker VM into swap. Fix: in Airflow, dbt uses the `session` target,
  a Spark session that lasts only as long as the task ([airflow.md, Gotchas](airflow.md#gotchas)).

## Limits

- The four dimension tables are rebuilt every run. Incremental dimensions would shorten the daily run.
- The session target runs one query at a time and starts a session per run. A long-lived Thrift Server with
  `threads: 2` (target `local`) removes the session cost.
