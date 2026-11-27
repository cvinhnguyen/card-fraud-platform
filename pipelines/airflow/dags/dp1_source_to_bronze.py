"""DP1: core banking sources -> bronze Delta tables, unchanged, then validated, then published (Write-Audit-Publish).

Runs daily for business day `ds`. The core banking system exports day ds into `export_date = ds + 1` between 01:00
and 03:00, so the run waits for that folder before reading it. The run uses `ds + 1` rather than `data_interval_end`
because a manual run's data interval ends on ds itself. pipelines/spark/validate.py checks the same export date.

The export is the one source another department delivers as files, so it goes through Write-Audit-Publish
(docs/data-platform/novel_lakefs_wap.md). bronze.raw_transactions lives in the lakeFS repository `bronze`. The run
appends the new export on its own branch `dp1_<YYYYMMDD>`, and the checks read that branch. Only a run that passed is
merged into main. The metastore table points at main, and silver and Trino read that table. A failed run leaves main
as it was and its branch in place to inspect.

| Task | What it does |
|---|---|
| `create_branch` | lakeFS branch `dp1_<YYYYMMDD>` from main (an older one of the same day is replaced) |
| `wait_for_export` | S3 sensor on `core-banking-export/transactions/export_date={{ macros.ds_add(ds, 1) }}/` (reschedule mode: frees the worker slot while waiting) |
| `snapshot_core_banking` | Spark JDBC: full snapshot of the 6 Postgres tables into `bronze.raw_*` (overwrite; Delta keeps the old versions) |
| `ingest_exports` | Spark: appends the new export dates to `raw_transactions` on the run's branch (mergeSchema for the 2024-07-01 auth columns) |
| `ingest_stream_landing` | Spark file stream (availableNow): Flink's raw authorization files -> `bronze.raw_card_authorizations` |
| `commit_branch` | lakeFS commit on the branch: the state the checks read and the merge publishes |
| `validate_dp1` | Great Expectations (GE) on Spark over the new export (on the branch) + every snapshot table, then publish results and gate |
| `merge_to_main` | lakeFS merge of the branch into main: the export becomes visible to silver and Trino in one step; branch deleted |
| `publish_bronze` | Airflow dataset event `lakehouse://bronze` for day `ds`: bronze has a new checked version |

DP1 starts no other pipeline. `dp2_bronze_to_silver` is scheduled on the bronze dataset, so it runs after any
publish of bronze, and it can also be run by hand at any time (it reads the last committed Delta version).
Every load is incremental by what bronze already holds, so a retry or a rerun of an old date adds nothing twice.
"""
from datetime import datetime

from airflow import DAG
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from datahub_airflow_plugin.entities import Dataset

from common import (BRONZE, CORE_DB_ENV, DEFAULT_ARGS, RELEASE_TAG, commit_branch, create_branch, merge_to_main, publish,
                    spark_job, validate)

BRANCH = "dp1_{{ ds_nodash }}"
TXN_ROOT = "s3a://bronze/" + BRANCH   # the run's lakeFS branch; readers use s3a://bronze/main
# Lineage of the lakeFS hop, declared here: OpenLineage sees the Spark write but not the merge, which is an API call.
# export -> ingest_exports -> raw_transactions in the lakeFS repository -> merge_to_main -> the metastore table.
EXPORT = Dataset("s3", "core-banking-export/transactions")
# OpenLineage names the Spark write the same: spark-defaults.conf strips dp1_<YYYYMMDD>/ (removePath.pattern).
LAKEFS_TXN = Dataset("s3", "bronze/raw_transactions")
TABLE = Dataset("hive", "bronze.raw_transactions")

with DAG("dp1_source_to_bronze", schedule="@daily", start_date=datetime(2026, 10, 1), catchup=False,
         max_active_runs=1, default_args=DEFAULT_ARGS, doc_md=__doc__, tags=["dp1", "bronze", RELEASE_TAG]) as dag:
    wait = S3KeySensor(task_id="wait_for_export", aws_conn_id="lakehouse_s3", bucket_name="{{ var.value.export_bucket }}",
                       bucket_key="transactions/export_date={{ macros.ds_add(ds, 1) }}/*.parquet", wildcard_match=True,
                       mode="reschedule", poke_interval=300, timeout=6 * 3600)
    branch = create_branch(BRANCH)
    snapshot = spark_job("snapshot_core_banking", "ingest_bronze.py", ["--part", "core_banking"], env=CORE_DB_ENV)
    exports = spark_job("ingest_exports", "ingest_bronze.py",
                        ["--part", "exports", "--until", "{{ macros.ds_add(ds, 1) }}", "--txn-root", TXN_ROOT],
                        inlets=[EXPORT], outlets=[LAKEFS_TXN])
    landing = spark_job("ingest_stream_landing", "ingest_bronze.py", ["--part", "landing"])

    [wait, branch] >> exports
    checks = validate("dp1", ["--txn-root", TXN_ROOT])   # reads the export on the run's branch
    merge = merge_to_main.override(inlets=[LAKEFS_TXN], outlets=[TABLE])(BRANCH)
    [snapshot, exports >> commit_branch(BRANCH), landing] >> checks >> merge >> publish(BRONZE)
