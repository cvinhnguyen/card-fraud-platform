# Automatic lineage with OpenLineage

**Status:** done; runs in every Spark driver and posts to DataHub GMS (compose profile `gov`); last measured after one
run of DP1, DP2 and DP3.

OpenLineage is an open standard for lineage events: which datasets and columns a job run read and wrote. Its Spark
listener reads the query plan of every Layer 1 Spark job, dbt included, and posts the events to
[DataHub](datahub.md), so the jobs hold no lineage code that could go stale. After one run of the three pipelines,
DataHub held 42 jobs and 57 job-dataset edges over 17 lakehouse tables, column lineage included. That took 5 config
lines and 9 declared `inlets`/`outlets`, where the course's hand-written way needs 57 statements.

Code: [`infra/conf/spark/spark-defaults.conf` L34-L44](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/spark/spark-defaults.conf#L34-L44) · [`infra/spark/Dockerfile` L8-L14](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/spark/Dockerfile#L8-L14) · [`pipelines/airflow/dags/common.py` L93-L102](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L93-L102)

![DataHub: silver.stg_transactions between bronze.raw_customers, bronze.raw_ref_province_mapping and bronze.raw_transactions (through build_silver and the MERGE job) and the jobs that read it](../images/datahub_lineage_silver.png)

## How it is wired

The listener sits between Layer 1's Spark jobs
([architecture.md](../architecture.md#layer-1-the-data-platform-top-band)) and DataHub's lineage graph. It covers
the batch pipelines ([spark_jobs.md](spark_jobs.md), [dbt_gold.md](dbt_gold.md)) and any job run by hand.

The Spark image includes the `openlineage-spark_2.13:1.53.0` jar ([`infra/spark/Dockerfile`
L8-L14](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/spark/Dockerfile#L8-L14)), so the
listener is in every Spark driver: the Spark containers, the Airflow image and the Thrift Server.
[`spark-defaults.conf` L37-L41](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/spark/spark-defaults.conf#L37-L41)
turns it on and points it at DataHub GMS, the metadata service:

```properties
spark.extraListeners                           io.openlineage.spark.agent.OpenLineageSparkListener
spark.openlineage.transport.type               http
spark.openlineage.transport.url                http://datahub-gms:8080
spark.openlineage.transport.endpoint           /openapi/openlineage/api/v1/lineage
spark.openlineage.namespace                    card-fraud-platform
```

After each Spark action, the listener posts one event with the job, its datasets and their columns. Each Airflow
task sets `spark.openlineage.appName = {{ dag.dag_id }}` through `SPARK_CONF` ([`common.py`
L93-L102](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L93-L102)),
so DataHub shows which pipeline ([airflow.md](airflow.md)) produced each table. Tables appear under the hive names
the validation assertions use, so lineage and checks share one entity.

Three DAG tasks declare the hops OpenLineage misses:

| Task | Hop OpenLineage misses | Declared |
|---|---|---|
| DP1's `ingest_exports` and `merge_to_main` (DP1 ingests to bronze) | the lakeFS merge, an API call | export -> repository -> table ([`dp1_source_to_bronze.py` L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py#L56)) |
| DP2's `build_silver` (DP2 builds silver and gold) | its MERGE into `silver.stg_transactions` loses the source `bronze.raw_transactions` | three bronze inputs, two silver outputs ([`pipelines/airflow/dags/dp2_bronze_to_silver.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_bronze_to_silver.py)) |

For DP1's branch write,
[`spark-defaults.conf`
L42-L44](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/spark/spark-defaults.conf#L42-L44)
also drops the branch from the dataset name ([novel_lakefs_wap.md](novel_lakefs_wap.md#how-it-is-wired)).

## Lineage of the three pipelines

DataHub's GraphQL API gave these counts after one run of DP1, DP2 and DP3 (the feature pipeline):

| | Count |
|---|---:|
| Spark pipelines (one per DAG) | 3 |
| Jobs (one per Spark action) | 17 / 22 / 3 = 42 |
| Job-dataset edges written by DP1 / DP2 / DP3 | 23 / 30 / 4 = 57 |
| Lakehouse tables with lineage | 17 (8 bronze, 2 silver, 7 gold) |
| Longest chain | core banking Postgres through bronze, silver and the gold fact to the features: 7 hops, 37 upstream entities |

Each Spark action becomes one DataHub job named `<dag>.<action>.<table>`, linked to the tables it read and wrote.
Tables carry hive URNs (DataHub's unique entity names) such as `bronze.raw_transactions`. DataHub links
`silver.stg_transactions` to its bronze inputs through the declared `build_silver`.
The export reaches bronze through the lakeFS repository and `merge_to_main`:

![DataHub lineage of bronze/raw_transactions in the lakeFS repository (16 columns): core-banking-export/transactions, then ingest_exports and its Spark job, then the repository dataset, then the hovered task merge_to_main of dp1_source_to_bronze, then bronze.raw_transactions](../images/datahub_lineage_bronze.png)

## Column-level lineage

For every output column, the listener reports its input columns and whether the column is a copy or a computation.
GMS keeps them because of `DATAHUB_OPENLINEAGE_CAPTURE_COLUMN_LEVEL_LINEAGE` ([`infra/docker-compose.yaml`
L573-L575](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L573-L575)).
For the fact built in [`pipelines/spark/build_gold_pyspark.py`
L68-L79](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_gold_pyspark.py#L68-L79),
DataHub shows 16 column mappings, for example:

| Output column (`fact_transaction`) | From | Kind |
|---|---|---|
| `transaction_id`, `card_id`, `merchant_id`, `txn_ts`, `txn_unit` | `silver.stg_transactions` (same names) | IDENTITY |
| `date_key` | `silver.stg_transactions.txn_date` | TRANSFORMATION (`date_format` + cast) |
| `customer_sk` | `dim_customer.customer_sk` (point-in-time join) | IDENTITY |

For silver, DataHub shows `stg_transactions.txn_unit <- raw_ref_province_mapping.new_unit_name`, the province lookup
in [`pipelines/spark/build_silver.py`
L20-L35](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L20-L35).
The course's table-level `inlets`/`outlets` cannot declare this.

## Lineage of a job no DAG declares

[`pipelines/spark/build_gold_pyspark.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_gold_pyspark.py)
is plain Spark with no DataHub code, and Airflow never runs it. Its first run brought its 5 output tables and 17
job-dataset edges into DataHub, column lineage included:

![DataHub: lineage of gold_pyspark.fact_transaction, created by the listener alone](../images/datahub_new_job_lineage.png)

## Compared with the course

In the course (lesson L12, DAG `orders_pipeline`), every task declares its tables by hand
(`inlets=[DatahubDataset(...)]`, `outlets=[...]`) or emits `UpstreamLineage` itself:

| | Course (L12): `inlets` / `outlets` / emitter | OpenLineage |
|---|---|---|
| Lineage statements to write | one per job input and output: 57 | 9 `inlets` / `outlets` on 3 tasks, 5 config lines, 1 jar |
| Column-level | no | yes (16 mappings on the fact) |
| New job / new table | edit the DAG | nothing |
| Can drift from the code | yes | no, except the 3 declared hops |
| Cost when DataHub is down | DAG code must handle it | listener logs the error, the job goes on |

## Run it

OpenLineage has nothing to run: with DataHub up, every Spark job posts its lineage.

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile batch --profile orch --profile gov up -d --build
# a job that no DAG declares: it appears in DataHub after its first run
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit \
    --conf spark.cores.max=2 --conf spark.executor.memory=1g /opt/jobs/build_gold_pyspark.py
```

## Gotchas

- `ContextFactory: Query execution is null: can't emit event` in the log comes from commands without a query plan,
  such as `SET`. It is harmless and needs no fix.
- `UnknownHostException: datahub-gms` in the listener log means events were lost while the jobs carried on: the
  container could not resolve `datahub-gms` while the Docker VM swapped. Fix: keep the VM out of swap; in Airflow,
  dbt uses the `session` target instead of the Thrift Server ([airflow.md, Gotchas](airflow.md#gotchas)).

## Limits

- The `save()` helper of [`pipelines/spark/ingest_bronze.py`
  L44-L55](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L44-L55)
  writes by path, then runs `CREATE TABLE ... LOCATION`, so DataHub gets an extra `s3` dataset next to the `hive` one.
  It registers no table for a DP1 run's lakeFS branch ([novel_lakefs_wap.md](novel_lakefs_wap.md)).
- DataHub gets one job per Spark action, so a task with 3 writes shows 3 jobs, tied to the task by the shared name.
