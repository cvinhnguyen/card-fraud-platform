# Airflow pipelines (DP1, DP2, DP3)

**Status:** done; runs nightly on Airflow 2.10.5 in the compose profile `orch`; last measured on the chain run of
2026-11-12.

Airflow runs Layer 1's three data pipelines (DP) each night: DP1 loads the sources into bronze, DP2 builds silver and
gold, and DP3 computes the daily card features. Each pipeline checks its output with Great Expectations on Spark
before it publishes its zone, and the publish starts the next pipeline, so a bad batch stops where it appears. On
2026-11-12 the chain processed business day 2026-11-08 in about 13 minutes, and Layer 2's load found all 200 sampled
cards in Redis with their offline values.

Code: [`pipelines/airflow/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/airflow) ·
[`pipelines/spark/validate.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/validate.py) ·
[`infra/airflow/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile)

![DAG list on 2026-11-12: 8 DAGs; dp2_bronze_to_silver, dp2_silver_to_gold, dp3_gold_to_features and feast_materialize scheduled on the datasets lakehouse://bronze, silver, gold and features](../images/airflow_dags.png)

## Pipelines and triggers

Airflow runs eight DAGs (directed acyclic graphs: pipelines of tasks). Four of them are the data pipelines, and each
reads one zone and writes the next. Bronze is an exact copy of the sources, silver is cleaned, gold is modeled and
holds the fraud labels, and the feature table holds per-card statistics for Layer 2's feature store. The Spark jobs
behind the tasks are in [spark_jobs.md](spark_jobs.md);
[architecture.md](../architecture.md#what-starts-the-pipelines-and-the-shared-services) shows what starts each
pipeline.

| DAG | Pipeline | Started by | Reads | Writes | Docs |
|---|---|---|---|---|---|
| `dp1_source_to_bronze` | DP1: ingest to bronze | daily (`@daily`) | Postgres `core_banking`, `s3://core-banking-export`, Flink's landing files | bronze `raw_*` | this page |
| `dp2_bronze_to_silver` | DP2: bronze to silver | dataset `lakehouse://bronze`, or by hand | bronze | silver `stg_*` | this page |
| `dp2_silver_to_gold` | DP2: silver to gold and the labels | dataset `lakehouse://silver`, or by hand | silver, bronze reference tables | gold `dim_*` / `fact_*`, `gold.label_transaction` | this page |
| `dp3_gold_to_features` | DP3: gold to features | dataset `lakehouse://gold`, or by hand | gold | `gold.feat_card_txn_stats_daily` | this page |
| `feast_materialize` | feature load into Redis (Layer 2) | dataset `lakehouse://features` | the Feast offline store | Redis (Feast online store) | [feature_store.md](../ml-platform/feature_store.md) |
| `drift_monitoring` | data drift (Layer 2) | daily | payments, labels, the `production` model | an MLflow run | [drift.md](../ml-platform/drift.md) |
| `rag_ingest` | RAG (retrieval-augmented generation) data pipeline (Layer 3) | the Jenkins pipeline `rag-pipeline`, or by hand | `s3://bank-documents` | Feast `card_support_kb` | [rag_pipeline.md](../llm-platform/rag_pipeline.md) |
| `datahub_metadata` | metadata ingestion into DataHub | daily | Postgres, Kafka, dbt | DataHub | [datahub.md](datahub.md) |

Of the data pipelines, only DP1 runs on a clock. Each pipeline ends with a `publish_<zone>` task whose Airflow
dataset event carries the business day `ds` and starts the pipeline that reads that zone. Every task also waits for
the same task of the previous run (`depends_on_past`), so a failed check stops that day and every later one
([the drill](#a-validation-that-stops-the-pipeline-drill)).

### The chain run of 2026-11-12

DP1 published `lakehouse://bronze` with `{"ds": "2026-11-08"}`, and DP2, DP3 and `feast_materialize` each started on
the previous DAG's event with the same day. At the end, `check_online` found the 200 sampled cards in Redis with the
offline values (0 missing, 0 stale). The DAG list at the top of the page shows the four dataset schedules; its red
counts are runs stopped by hand.

## DP1: source to bronze

[`dp1_source_to_bronze.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py)
loads three sources with Spark tasks in the `spark` pool. It waits for the export folder of the next day, because the
core banking system exports day `ds` the night after. The export lands on the lakeFS branch `dp1_<YYYYMMDD>`, the
checks read that branch, and only a passing run merges it into `main`
([novel_lakefs_wap.md](novel_lakefs_wap.md)):

```python
    [wait, branch] >> exports
    checks = validate("dp1", ["--txn-root", TXN_ROOT])   # reads the export on the run's branch
    merge = merge_to_main.override(inlets=[LAKEFS_TXN], outlets=[TABLE])(BRANCH)
    [snapshot, exports >> commit_branch(BRANCH), landing] >> checks >> merge >> publish(BRONZE)
```

| Task | What it does |
|---|---|
| `create_branch` | creates the lakeFS branch `dp1_<YYYYMMDD>` from `main` |
| `wait_for_export` | waits for `s3://core-banking-export/transactions/export_date={{ macros.ds_add(ds, 1) }}/*.parquet`, freeing its worker slot between checks |
| `snapshot_core_banking` | JDBC snapshot of the 6 Postgres tables (overwrite; Delta keeps the old versions) |
| `ingest_exports` | appends new export dates to `raw_transactions` on the run's branch |
| `ingest_stream_landing` | loads Flink's raw authorization files into `bronze.raw_card_authorizations` |
| `commit_branch` | commits the branch with the Airflow run id |
| `validate_dp1.run_expectations` | 45 expectations on 8 tables, the export read from the branch |
| `validate_dp1.publish_results` | logs one line per expectation and fails the run if any failed |
| `merge_to_main` | merges the branch into `main` (readers see the export in one step) and deletes the branch |
| `publish_bronze` | emits `lakehouse://bronze` with day `ds` |

The run for business day 2026-11-08 is all green, ending with `merge_to_main`
([Write-Audit-Publish](novel_lakefs_wap.md#4-the-corrected-export-is-published)) and `publish_bronze`:

![dp1_source_to_bronze graph of the run of 2026-11-08: create_branch, wait_for_export, ingest_exports, commit_branch, snapshot_core_banking, ingest_stream_landing, validate_dp1, merge_to_main and publish_bronze, all success, ending in the dataset lakehouse://bronze/](../images/airflow_dp1_graph.png)

## DP2: bronze to silver to gold

DP2 is two DAGs, one per zone it writes.
[`dp2_bronze_to_silver.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_bronze_to_silver.py)
runs on the dataset `lakehouse://bronze`:

| Task | What it does |
|---|---|
| `build_silver` | drops duplicates, maps 63 provinces to 34 units, fills `auth_method` for old rows and MERGEs into `silver.stg_transactions`; writes `silver.stg_customers` |
| `validate_dp2_silver` | 13 expectations, including silver rows = distinct ids of the bronze export (dedup lost nothing) and a unique `transaction_id` |
| `publish_silver` | emits `lakehouse://silver` |

This run started 1 minute after DP1 published:

![dp2_bronze_to_silver graph, run of 2026-11-12 13:03, started by the dataset lakehouse://bronze/: build_silver, validate_dp2_silver, publish_silver, ending in the dataset lakehouse://silver/](../images/airflow_dp2_silver_graph.png)

[`dp2_silver_to_gold.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_silver_to_gold.py)
runs on the dataset `lakehouse://silver`:

| Task | What it does |
|---|---|
| `dbt_build` | dbt-spark builds the dims (`dim_customer` as SCD2, which keeps every past version) and the incremental `fact_transaction`, then runs the dbt tests; a failing test fails the task |
| `dbt_docs` | `dbt docs generate`: manifest and catalog for the docs site and DataHub |
| `build_labels` | writes `gold.label_transaction` as of `ds` |
| `validate_dp2_gold` | 17 expectations on the new fact rows, `dim_customer` and the labels as of `ds` |
| `publish_gold` | emits `lakehouse://gold` |

Because `dp2_silver_to_gold` runs on `publish_silver`, a bad silver batch never reaches gold through the schedule. A
run by hand can read unchecked data ([Limits](#limits)). The labels read silver, so they run next to dbt, and the
gold validation waits for both:

![dp2_silver_to_gold graph, run of 2026-11-12 13:04, started by the dataset lakehouse://silver/: dbt_build (then dbt_docs) in parallel with build_labels, validate_dp2_gold, publish_gold, ending in the dataset lakehouse://gold/](../images/airflow_dp2_graph.png)

## DP3: gold to features

[`dp3_gold_to_features.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp3_gold_to_features.py)
runs on the dataset `lakehouse://gold`:

| Task | What it does |
|---|---|
| `build_features` | builds `feat_card_txn_stats_daily` (windows end the day before `event_timestamp`); fails if a brute-force recount of 500 random rows differs (leakage check) |
| `validate_dp3` | checks the rows of `ds` (`event_timestamp` = `ds` + 1): one row per card, no NULL keys, counts >= 0, ratios in [0, 1] |
| `publish_features` | emits `lakehouse://features`, which starts Layer 2's `feast_materialize` |

![dp3_gold_to_features graph, run of 2026-11-12 13:08, started by the dataset lakehouse://gold/: build_features, validate_dp3, publish_features, ending in the dataset lakehouse://features/](../images/airflow_dp3_graph.png)

## Ingest and validate stages

Each data pipeline in
[`pipelines/airflow/dags/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/airflow/dags)
has an ingest and a validate stage:

| DAG | Ingest stage | Validate stage |
|---|---|---|
| `dp1_source_to_bronze` | Postgres snapshot, new export files, Flink landing files -> `bronze.raw_*` | Great Expectations (GE) on the new export, the snapshot tables and `raw_card_authorizations` (45 expectations on 8 tables) |
| `dp2_bronze_to_silver` | `stg_*` (PySpark) | GE on silver |
| `dp2_silver_to_gold` | gold dims and fact (dbt-spark), labels as of `ds` | GE on gold and labels; dbt tests |
| `dp3_gold_to_features` | `feat_card_txn_stats_daily` | GE on the feature rows of `ds` |

[`validate.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/validate.py)
runs Great Expectations 0.18 in a Spark driver on the slice the run wrote, so its cost does not grow with the table
([`validate.py` L157-L172](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/validate.py#L157-L172)).
It uses Spark because a 100 GB daily export at bank scale does not fit a pandas DataFrame. Its first step,
`run_expectations`, writes `s3://lakehouse/_validation/<suite>/ds=<ds>/results.json`; in DP1 it reads
`bronze.raw_transactions` from the run's branch
([`validate.py` L34-L38](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/validate.py#L34-L38)).
The second step, `publish_results`, fails the run if any expectation failed, so the reason for a stop is always
recorded. With DataHub up, the results also go there as assertions.

A run can cover several days, because published versions can share a run
([Datasets, retries and idempotency](#datasets-retries-and-idempotency)). So each suite checks every business day
after its newest passed check, up to `ds`. Usually that is `ds` alone, and a failed day stays in the range until it
passes.

`validate()` in
[`common.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py)
builds the two steps:

```python
    failed = [r for r in report["results"] if not r["success"]]
    if failed:
        raise AirflowException(f"{len(failed)} of {len(report['results'])} expectations failed: "
                               + "; ".join(f"{r['table']} {r['expectation']}" for r in failed[:5]))
    return f"s3://{Variable.get('lakehouse_bucket')}/{key}"


def validate(suite: str, args: list[str] | None = None) -> TaskGroup:
    """Validate stage: GE expectations run in Spark (pipelines/spark/validate.py), then the results are published and gate
    the pipeline. The publish step is separate so the results are recorded even when the data is bad."""
    with TaskGroup(f"validate_{suite}") as group:
        run = spark_job("run_expectations", "validate.py", ["--suite", suite, "--ds", DAY, *(args or [])],
                        conf={"spark.pyspark.driver.python": GE_PYTHON})
        run >> publish_results(suite, DAY)
    return group
```

`publish_results` for DP2's silver suite on 2026-10-15 logged one ok line per expectation and sent 13 assertion
results to DataHub. It ran in `dp2_bronze_to_gold`, before DP2 was split:

![publish_results of DP2 silver for 2026-10-15, in dp2_bronze_to_gold before DP2 was split: one ok line per expectation, 13 assertion results sent to DataHub](../images/airflow_validate_log.png)

### A validation that stops the pipeline (drill)

The drill duplicated one row in `silver.stg_transactions`, as a broken dedup would, and reran DP2's validation for
2026-10-15. `publish_results` raised `AirflowException: 2 of 13 expectations failed` (row count and uniqueness) and
sent all 13 results to DataHub. The failed task stopped dbt, labels and DP3, and `depends_on_past` held the next
day's run. `RESTORE TABLE silver.stg_transactions TO VERSION AS OF 11` (Delta time travel) removed the bad row, and
the rerun passed 13 of 13.

The screenshots come from `dp2_bronze_to_gold`, the single DP2 DAG of that time. Today the same failure stops
`dp2_bronze_to_silver` before `publish_silver`, so no event starts gold or DP3.

![publish_results failing on the duplicate, in dp2_bronze_to_gold before DP2 was split](../images/airflow_validate_fail.png)

![after the restore, in dp2_bronze_to_gold before DP2 was split: try 2 and 3 red, try 4 green, 13/13 ok](../images/airflow_validate_recovered.png)

## Spark tasks, connections and datasets

### Spark tasks

Every Spark task comes from one helper, `spark_job()`, which sets the connection, the S3 environment and the `spark`
pool
([`common.py` L105-L112](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L105-L112)).
The pool has 1 slot, because the 3 GB worker holds one 1.5 GB executor with room left for the Thrift Server of the
dbt profile. Overlapping DAG runs therefore queue in Airflow, not inside Spark.

- Standalone Spark has no cluster deploy mode for Python, so the driver runs in the scheduler and the executors on
  the Spark cluster. The scheduler image copies Spark 4.1.3 and its Java runtime from the Spark image
  ([`infra/airflow/Dockerfile` L39-L47](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile#L39-L47)).
- The jars are baked into the image, so nothing downloads at run time
  ([docker_optimization.md](../performance/docker_optimization.md)).
- Every Spark task sets `spark.driver.bindAddress` to `0.0.0.0`, because the scheduler's hostname resolves to a
  network the executors cannot reach
  ([`common.py` L98-L100](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L98-L100)).
- In `dp2_silver_to_gold`, dbt's `session` target opens its own Spark session inside the task, with the same settings
  as `spark_job()`. The Spark Thrift Server is for interactive use ([Gotchas](#gotchas)).

### Connections and variables

`airflow-init` creates the connections, variables and `spark` pool from `infra/.env`, and stores passwords encrypted
with the Fernet key, Airflow's key for stored secrets
([`setup_airflow.py` L64-L74](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/setup_airflow.py#L64-L74)).
The DAG code holds no host name or credential. The data pipelines use these:

| Connection | Type | Used by |
|---|---|---|
| `spark_lakehouse` | spark, `spark://spark-master:7077`, client mode | every Spark task |
| `core_banking_db` | postgres, `postgres:5432/core_banking` | DP1 snapshot |
| `lakehouse_s3` | aws, endpoint `http://seaweedfs:8333` | S3 sensor, S3 credentials of the drivers, GE results |
| `lakefs` | http, `http://lakefs:8000` | DP1 branch, commit and merge; lakeFS keys of the drivers |
| `spark_thrift` | generic, `spark-thrift:10000` | BI tools; no DAG uses it |
| `kafka_broker` | generic, `kafka:19092` | DataHub ingestion of the topics |
| `datahub_rest_default` | datahub_rest, `http://datahub-gms:8080` | DataHub listener, GE results |

| Variable | Value |
|---|---|
| `spark_jobs_dir` | `/opt/release/current/spark` (the live release, see [Releases](#releases-cicd)) |
| `dbt_project_dir`, `dbt_artifacts_dir` | `/opt/release/current/dbt`, `/opt/airflow/dbt-artifacts` |
| `batch_release` | the commit of the live release, set by Jenkins |
| `export_bucket`, `lakehouse_bucket`, `validation_prefix` | `core-banking-export`, `lakehouse`, `_validation` |

The Connections page shows hosts and descriptions only:

![Admin menu, Connections: hosts and descriptions only, passwords encrypted](../images/airflow_connections.png)

![Admin menu, Variables: the 6 variables, spark_jobs_dir, dbt_project_dir, dbt_artifacts_dir, export_bucket, lakehouse_bucket, validation_prefix](../images/airflow_variables.png)

### Datasets, retries and idempotency

No pipeline starts another or knows which one writes its input. Readers of the Delta tables get the last committed
version, so DP2 can run by hand at any time, even while DP1 writes.

A run started by an event works on the event's day, and a run by hand uses its own `ds`. Each published version
starts its own run, queued by `max_active_runs=1`. Versions published within one scheduler loop share a run, which
takes the newest day; loads are incremental, so no row is skipped.

- Every task has `depends_on_past`
  ([`common.py` L36-L38](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L36-L38)).
  Without it, a day can run before a failed earlier day, whose labels are then skipped as already written.
- XCom (Airflow's store for small values between tasks) carries only a results file path. Data moves through the
  lakehouse.
- Tasks are idempotent, so a retry adds nothing twice. Bronze appends only missing export dates, silver and the fact
  MERGE on `transaction_id`, labels skip an `as_of` already written, and the rest is rewritten whole.
- `common.py` defines one dataset per zone, `DAY` (the triggering event's day, else the run's `ds`) and `publish()`,
  which puts the day and the release on the event
  ([`common.py` L45-L71](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L45-L71)):

```python
BRONZE, SILVER, GOLD, FEATURES = (Published(f"lakehouse://{zone}") for zone in ("bronze", "silver", "gold", "features"))
# Business day of a run: the day carried by the dataset event that started it, or the run's own ds when it is
# scheduled (DP1, the source-to-bronze DAG) or started by hand. Each published version starts its own run.
# Versions published within one scheduler loop share a run, which takes the newest day. Airflow gives the events
# unsorted, so DAY_EXPR sorts them by time. The loads are incremental, so no row is skipped.
# The day is rendered into shell commands and Spark arguments, and a dataset event can also be posted through the
# Airflow API with any text in it. ds_format parses the value as YYYY-MM-DD and writes it back, so anything that is
# not a date fails the task while it renders, before a command runs.
DAY_EXPR = ("macros.ds_format(((triggering_dataset_events.values() | first | sort(attribute='timestamp') | last)"
            ".extra['ds'] "
            "if triggering_dataset_events else ds), '%Y-%m-%d', '%Y-%m-%d')")
DAY = "{{ " + DAY_EXPR + " }}"


def publish(zone: Published):
    """Last task of a pipeline: tell Airflow the zone has a new checked version; the business day travels on the event."""
    @task(task_id=f"publish_{zone.uri.rstrip('/').rsplit('/', 1)[-1]}", outlets=[zone])   # Airflow may add a final /
    def announce(day: str, *, outlet_events=None, dag_run=None) -> str:
        """Attach the business day and the code release to the dataset event the scheduler creates when this task
        succeeds: each published version of a zone says which release wrote it. A run started with the conf
        {"check_only": true} (the release check of pipelines/airflow/Jenkinsfile) skips this task: no event, so no
        later pipeline starts on a rerun of data it already has. Skipped still counts for depends_on_past."""
        if dag_run is not None and (dag_run.conf or {}).get("check_only"):
            raise AirflowSkipException("release check run: the zone is not announced")
        outlet_events[zone].extra = {"ds": day, "release": RELEASE}
        return day
    return announce(DAY)
```

## Releases (CI/CD)

The Jenkins job `batch-pipelines` ([`pipelines/airflow/Jenkinsfile`](../../pipelines/airflow/Jenkinsfile)) releases
the DAGs, the Spark jobs, the dbt project and the `ml/` code of the Layer 2 DAGs together, as a copy of one commit.

Airflow reads this code through the symlink `/opt/release/current` in the Docker volume `fraud_batch_release`. A
release copies the commit into `/opt/release/<sha>/` and moves the symlink, so DAGs, jobs and dbt switch together
while Airflow keeps running. This git-sync pattern fits because Jenkins holds only the Airflow admin credential.
Before the first release, `current` points at the working tree, so `docker compose up` works without Jenkins
([`pipelines/airflow/release.sh`](../../pipelines/airflow/release.sh)).

| Stage | What it checks or does |
|---|---|
| Lint | `ruff check --select E9,F` on `pipelines/airflow` and `pipelines/spark` |
| Unit tests | the ml library's tests and `pipelines/airflow/test_release.sh` |
| DAG check | every DAG file imports, and each batch DAG has exactly its tasks ([`check_dags.py`](../../pipelines/airflow/check_dags.py)) |
| dbt parse | models, refs and tests resolve; `dbt build` needs the lakehouse, so it runs in DP2 |
| Release | copies the commit, moves `current`, sets the Variable `batch_release` |
| Scheduler parsed it | waits until every batch DAG has the tag `release:<sha>` and Airflow reports no import error |
| Run + checks | runs `dp2_bronze_to_silver` with the conf `check_only` and prints its GE results; the run skips its publish, so gold, features and materialize meet the release on the next real night |

If a stage after the switch fails, the job moves `current` back to the previous release and restores silver to the
Delta versions it kept before the check run
([`pipelines/spark/table_versions.py`](../../pipelines/spark/table_versions.py)). It also deletes the failed check
run, which would otherwise hold back every later run (`depends_on_past`).

| Where the version shows | What it shows |
|---|---|
| the Variable `batch_release` | the release Jenkins set |
| the tag `release:<sha>` on each batch DAG | what the scheduler parsed (`release:local` = the working tree) |
| the dataset event of each published zone | `"release": "<sha>"` |
| the lakeFS commit of each DP1 load | metadata `release` |
| the Spark conf `spark.fraud.release` | the Spark UI and the history server |

To roll back by hand, run the command below. Airflow picks up the change within a minute.

```bash
docker run -i --rm --user 0 --entrypoint sh -v fraud_batch_release:/opt/release fraud/airflow:2.10.5 \
  -s switch previous < pipelines/airflow/release.sh        # or: switch local, switch <sha>, show
```

## Backfill run

The backfill of 2026-10-12 to 2026-10-15 reloaded 4 export dates, and all 12 DAG runs (3 DAGs x 4 business days)
succeeded. It ran before DP2 was split ([Limits](#limits)). First, `rewind_days.py --from 2026-10-12` deleted those
dates and restored the labels to their 2026-09-30 version
([`pipelines/spark/rewind_days.py` L50-L60](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/rewind_days.py#L50-L60)).

Every expectation passed:

| Check | Rows or count |
|---|---|
| bronze export | 7,974-8,115 rows per day (duplicates included) |
| silver | distinct ids of that export (7,869 for 2026-10-12) |
| fact | 7,776 settled rows for 2026-10-12 |
| expectations per day across the four suites | 45 + 13 + 17 + 13 |

All 4 DP2 runs were green. The mean run took 01:13:57 and the longest 02:47:38:

![dp2_bronze_to_gold grid, before DP2 was split: 4 backfill runs, every task green; mean run 01:13:57, max 02:47:38](../images/airflow_dp2_grid.png)

### Timing

The first day's chain took 30 minutes: DP1 4 min, DP2 20 min and DP3 6 min. Later days took longer for reasons
outside the DAGs ([Gotchas](#gotchas)).

## Run it

Run these from the repo root after loading the source data ([getting_started.md](../getting_started.md)). The UI is
at http://127.0.0.1:8082 (user `admin`, password `AIRFLOW_ADMIN_PASSWORD` in `infra/.env`).

```bash
python infra/make_env.py                                              # adds the Airflow secrets to infra/.env
docker compose -f infra/docker-compose.yaml --profile core --profile batch --profile orch up -d --build
# with lineage + validation results in DataHub: add --profile gov (DataHub); without it: DATAHUB_ENABLED=false in infra/.env
docker exec airflow-scheduler airflow dags unpause dp2_bronze_to_silver   # DAGs start paused; these run on dataset events
docker exec airflow-scheduler airflow dags unpause dp2_silver_to_gold
docker exec airflow-scheduler airflow dags unpause dp3_gold_to_features
docker exec airflow-scheduler airflow dags backfill dp1_source_to_bronze -s 2026-10-12 -e 2026-10-15
# keep dp1 paused for this: unpaused, the scheduler also starts the latest interval (catchup=False), which here
# would load several export days at once
```

## Gotchas

- Tasks fail at random on name lookups (`Unable to execute HTTP request: seaweedfs`). The Thrift Server's 1 GB driver
  and 1 GB executor, next to DataHub, pushed the 8 GB Docker VM into swap and broke Docker's DNS. Fix: in Airflow,
  dbt runs on the `session` target ([Spark tasks](#spark-tasks)).
- The Docker engine hangs with C: full. The Spark worker kept every application's work dir with its own jars (a 94 GB
  layer). Fix: the worker cleans finished applications (`SPARK_WORKER_OPTS`), and the idempotent runs were rerun.
- Runs are I/O bound with Docker's disk on a USB HDD. Fix: on 2026-10-19 it moved to the C: SSD
  (`C:\DockerDesktopWSL`).

## Limits

- A run by hand reads the last committed Delta version, which is checked only if the writer's last run passed. Only
  the bronze export is checked before readers see it.
- A DAG run in progress when `current` moves runs its next tasks on the new release.
- The dataset-driven layout has not been backfilled yet ([Backfill run](#backfill-run)).
