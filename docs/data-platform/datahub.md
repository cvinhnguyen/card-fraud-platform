# DataHub: tables, lineage, validation

**Status:** done; runs in the compose profile `gov`; last counted after the pipeline runs of 2026-10-12 to
2026-10-15.

DataHub v1.5.0.6, the course version, is the platform's metadata catalog (data governance in the course's terms). It
holds the lakehouse tables, their lineage from the core banking sources to the features, the Airflow pipelines that
produce them and every validation result. When a number in a report looks wrong, DataHub shows which job wrote it
from which sources, and whether that day's checks passed. After the runs of 2026-10-12 to 2026-10-15 it held 22
lakehouse tables and 115 assertions, and the feature table's lineage reached the core banking Postgres tables in 7
hops. DataHub is one of the shared services under the three layers
([architecture.md, shared services](../architecture.md#what-starts-the-pipelines-and-the-shared-services)). The
Layer 1 (data platform) pipelines feed it as they run, and so does Layer 3's RAG data pipeline
([rag_pipeline.md](../llm-platform/rag_pipeline.md)).

Code: [`infra/docker-compose.yaml` L493-L602](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L493-L602) ·
[`pipelines/airflow/dags/datahub_metadata.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/datahub_metadata.py) ·
[`pipelines/airflow/dags/datahub_recipes/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/airflow/dags/datahub_recipes)

![Feature table: impact analysis upstream, all degrees, 37 entities (19 datasets, 18 tasks)](../images/datahub_impact_feat.png)

## What reaches DataHub

GMS, the metadata service, stores everything in DataHub's own
Postgres and OpenSearch, with the core Kafka as its event bus, and people read it through the UI.

| What | Sent by | How |
|---|---|---|
| Lakehouse tables, their schema and column-level lineage | every Spark job, dbt included | OpenLineage listener in [`infra/conf/spark/spark-defaults.conf` L34-L44](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/spark/spark-defaults.conf#L34-L44), posting to GMS ([openlineage.md](openlineage.md)) |
| DAGs, tasks, task runs | Airflow | DataHub's Airflow listener (`acryl-datahub-airflow-plugin`) |
| Validation results (Great Expectations, GE) | `publish_results` task of every validate stage ([`pipelines/airflow/dags/common.py` L115-L171](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L115-L171)) | an assertion and a run event per expectation, on the table |
| Core banking tables, Kafka topics, dbt models, docs and tests | `datahub_metadata` DAG | one `datahub ingest` per recipe in [`datahub_recipes/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/airflow/dags/datahub_recipes) |

The daily `datahub_metadata` DAG ingests what no listener sees, with one `datahub ingest` per recipe
([`datahub_metadata.py`
L33-L37](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/datahub_metadata.py#L33-L37)):

```python
with DAG("datahub_metadata", schedule="@daily", start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1,
         default_args={**DEFAULT_ARGS, "depends_on_past": False}, doc_md=__doc__, tags=["governance", RELEASE_TAG]) as dag:
    for name in ["core_banking", "kafka_topics", "dbt"]:
        recipe = {"kafka_topics": "kafka"}.get(name, name)
        BashOperator(task_id=name, bash_command=f"{DATAHUB} ingest -c {RECIPES}/{recipe}.yml", env=ENV, append_env=True)
```

## What DataHub holds

DataHub's GraphQL API gave these counts after the pipeline runs of 2026-10-12 to 2026-10-15. They predate the split
of DP2 into two DAGs and the move of `bronze.raw_transactions` to lakeFS ([novel_lakefs_wap.md](novel_lakefs_wap.md)).

| Entity | Count |
|---|---:|
| Lakehouse tables (hive): 8 bronze, 2 silver, 7 gold + 5 of `gold_pyspark` | 22 |
| Core banking tables (Postgres) | 6 |
| Kafka topics | 4 |
| dbt models and sources (merged with their hive tables) | 10 |
| Pipelines: Airflow DAGs and their Spark jobs | 4 + 4 |
| Spark jobs: 42 in the DP pipelines + 11 of `gold_pyspark` | 53 |
| Airflow tasks | 22 |
| Job-dataset lineage edges | 74 |
| Assertions: 88 from GE + 27 from the 22 dbt tests (a test on two tables counts once per table) | 115 |

### Tables of every zone

Each table sits in its zone container. A table that dbt builds is merged with its model, so one entity carries the
SQL, docs, tests and lineage. Filtering on Hive gives 22 results:

![DataHub datasets filtered on platform Hive: 22 results, each in its zone container; raw_accounts carries both the dbt and the Hive icon](../images/datahub_tables.png)

### Lineage from the source to the features

Upstream of the feature table, impact analysis at *all degrees* finds 37 entities (19 datasets, 18 tasks) and
reaches the core banking Postgres tables in 7 hops. Its direct inputs are `gold.fact_transaction` and
`bronze.raw_disputes`:

![Feature table lineage: built from gold.fact_transaction and bronze.raw_disputes](../images/datahub_lineage_feat.png)

`silver.stg_transactions` sits in the middle. OpenLineage reports DP2's MERGE without its source, so the task
`build_silver` declares its inputs ([openlineage.md](openlineage.md#how-it-is-wired),
[`dp2_bronze_to_silver.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_bronze_to_silver.py)):

![silver.stg_transactions lineage: upstream bronze.raw_customers, bronze.raw_ref_province_mapping and bronze.raw_transactions through build_silver and the MERGE job; downstream dbt, gold.dim_date, gold.fact_transaction and gold_pyspark.fact_transaction](../images/datahub_lineage_silver.png)

### Which pipeline produced a table

Each table's upstream job carries the DAG's name, because every Spark task sets `spark.openlineage.appName` to the
DAG id ([`common.py`
L93-L100](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L93-L100)).

DP1 publishes `bronze.raw_transactions` with a lakeFS merge, an API call OpenLineage cannot see, so the DAG declares
that hop
([`pipelines/airflow/dags/dp1_source_to_bronze.py`
L40-L45](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py#L40-L45),
[novel_lakefs_wap.md](novel_lakefs_wap.md#how-it-is-wired)):

![DataHub lineage of bronze/raw_transactions in the lakeFS repository (16 columns): core-banking-export/transactions, then ingest_exports and its Spark job, then the repository dataset, then the hovered task merge_to_main of dp1_source_to_bronze, then bronze.raw_transactions](../images/datahub_lineage_bronze.png)

Each Airflow DAG is an entity with its documentation, tasks and runs:

![The Airflow pipeline dp2_bronze_to_gold in DataHub with its DAG doc, before DP2 was split into two DAGs](../images/datahub_airflow_dp2.png)

### Validation results

Each GE result becomes an `AssertionInfo` (what is checked) and an `AssertionRunEvent` (this run's result), next to
the dbt tests ([dbt_gold.md](dbt_gold.md)). The assertion id hashes table, expectation and column, so every run
lands on the same assertion
([`common.py`
L130-L147](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L130-L147)):

```python
    for r in report["results"]:
        dataset = make_dataset_urn(r.get("platform", "hive"), r["table"], "PROD")   # Layer 3 results name feast
        col = r["kwargs"].get("column")
        urn = make_assertion_urn(datahub_guid({"table": r["table"], "expectation": r["expectation"], "column": col}))
        info = AssertionInfoClass(type=AssertionTypeClass.DATASET, description=f"{r['expectation']} {r['kwargs']}",
                                  datasetAssertion=DatasetAssertionInfoClass(
                                      dataset=dataset, operator=AssertionStdOperatorClass._NATIVE_,
                                      nativeType=r["expectation"],
                                      nativeParameters={k: str(v)[:200] for k, v in r["kwargs"].items()},
                                      scope=DatasetAssertionScopeClass.DATASET_COLUMN if col else DatasetAssertionScopeClass.DATASET_ROWS,
                                      fields=[f"urn:li:schemaField:({dataset},{col})"] if col else []))
        result = AssertionResultClass(type=AssertionResultTypeClass.SUCCESS if r["success"] else AssertionResultTypeClass.FAILURE,
                                      unexpectedCount=r["unexpected_count"], rowCount=r["element_count"],
                                      nativeResults={"observed_value": str(r["observed_value"]), "filter": str(r["filter"])})
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=info))
        emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=AssertionRunEventClass(
            timestampMillis=now, runId=run_id, asserteeUrn=dataset, assertionUrn=urn,
            status=AssertionRunStatusClass.COMPLETE, result=result)))
```

`silver.stg_transactions` carries its 10 GE checks and the dbt reconciliation test, all passing after the silver
validation drill in [airflow.md](airflow.md):

![silver.stg_transactions, Quality summary: 10 passing](../images/datahub_quality_silver.png)

![silver.stg_transactions, assertions: Passing (10), External (11), the dbt reconciliation test and the GE checks](../images/datahub_assertions_silver.png)

### A job Airflow does not run

[`build_gold_pyspark.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_gold_pyspark.py),
the hand-written comparison for dbt that Airflow never runs, appears after its first run through the listener alone:

![Lineage of gold_pyspark.fact_transaction, created by the listener alone](../images/datahub_new_job_lineage.png)

Its column-level lineage (16 column mappings) is readable through the API; the lineage canvas does not
draw it ([Limits](#limits)).

## Run it

DataHub needs the `gov` profile next to the batch stack and Airflow:

```bash
python infra/make_env.py      # DATAHUB_ADMIN_PASSWORD in infra/.env, written to the frontend's user.props
docker compose -f infra/docker-compose.yaml --profile core --profile batch --profile orch --profile gov up -d --build
docker exec airflow-scheduler airflow dags trigger datahub_metadata    # core banking tables, Kafka topics, dbt
```

Then open the UI at http://127.0.0.1:9002 and log in as `datahub` with `DATAHUB_ADMIN_PASSWORD` from `infra/.env`.
GMS listens on 127.0.0.1:8083.

## Gotchas

- Nothing was stored or searchable, although OpenLineage events got HTTP 200. The course compose sets
  `SPRING_KAFKA_PROPERTIES_USE_LATEST_VERSION` and `AUTO_REGISTER_SCHEMAS` on both system-update and GMS, so GMS's
  consumers fail with `lookUpSchemaUnderSubject method not implemented` from the internal schema registry and stop.
  Fix, as in DataHub's quickstart: set them on system-update only ([`infra/docker-compose.yaml`
  L540-L545](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L540-L545)).
- GMS consumes the legacy topic `MetadataChangeEvent_v4`, which neither system-update nor the broker creates. Fix:
  `infra/init_infra.py` creates it
  ([`init_infra.py`
  L16-L18](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/init_infra.py#L16-L18)).
- Docker's DNS failed when the 8 GB Docker VM swapped. Fix: run DataHub next to the batch stack without the Spark
  Thrift Server ([airflow.md](airflow.md)).
- `acryl-datahub-airflow-plugin` 1.6.x needs Airflow 3, and 1.5.0.6 pins a build no longer on PyPI. Fix: 1.5.0.17
  works with Airflow 2.10 and the v1.5.0.6 server
  ([`infra/airflow/Dockerfile`
  L54-L61](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile#L54-L61)).

## Limits

- The lineage canvas draws column edges only for tables with a schema in DataHub, which tables written by path do
  not get.
