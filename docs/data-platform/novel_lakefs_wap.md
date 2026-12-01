# Novel idea: Write-Audit-Publish for the nightly export with lakeFS

**Status:** done with limits; part of every DP1 run on Airflow, with lakeFS 1.88 in compose profile `batch`; last
measured on the runs of 2026-10-24 and the DataHub check of 2026-10-25.

In this Layer 1 novel idea, DP1 (the pipeline that ingests the sources into bronze) loads the nightly core banking
export with Write-Audit-Publish on [lakeFS](https://docs.lakefs.io/), which adds Git-like branches, commits and merges
to object storage. Each run writes and checks the export on its own branch, and merges into `main`, which readers use,
only if every check passed. A broken export therefore never reaches readers. In the run of 2026-10-24, an export with 20
card numbers stayed on its branch while `main` held 0 and DP2 did not start; one merge then published the corrected
export.

The EDAI course covered Delta Lake and Great Expectations, used here unchanged, but not lakeFS or Write-Audit-Publish.

Code: [`infra/init_lakefs.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/init_lakefs.py) · [`pipelines/airflow/dags/common.py` L184-L229](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L184-L229) · [`pipelines/airflow/dags/dp1_source_to_bronze.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py) · [`infra/docker-compose.yaml` L190-L216](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L190-L216)

```mermaid
flowchart LR
    e[("core-banking-export<br/>export_date=ds+1")] --> i["ingest_exports<br/>append on branch dp1_ds"]
    c["create_branch<br/>dp1_ds from main"] --> i
    i --> k["commit_branch"]
    k --> v{"validate_dp1<br/>Great Expectations reads the branch"}
    v -- "all passed" --> m["merge_to_main<br/>branch deleted"]
    v -- "a check failed" --> s["run stops<br/>main unchanged, branch kept"]
    m --> r[("main: bronze.raw_transactions<br/>silver, dbt, Trino")]
```

## Problem

Another department exports each business day's card transactions as Parquet, and DP1 appends them to
`bronze.raw_transactions`. DP1 used to check after the append, so bad rows were already queryable, and removing them
took a Delta `DELETE` plus a `VACUUM`. The worst bad delivery carries real card numbers (PAN) instead of tokens, and
PCI DSS (the card industry's data security standard) v4.0 requirement 3.5.1 asks for the PAN to be unreadable
anywhere it is stored.

DP1 is the first Airflow pipeline of the data platform ([airflow.md](airflow.md),
[spark_jobs.md](spark_jobs.md#dp1-source-to-bronze)). In the overview, this is the DP1 paragraph of
[Layer 1](../architecture.md#layer-1-the-data-platform-top-band) and arrow B5 of the
[system diagram](../architecture.md#numbered-arrows).

## Scope: one table, chosen by who delivers it

The export is the only input another department delivers, so it is the only table on lakeFS. The others stay on
SeaweedFS, the platform's object store.

| Bronze source | Delivered by | Write | Through lakeFS |
|---|---|---|---|
| `raw_transactions` (nightly Parquet export) | another department, as files | append | yes |
| `raw_customers`, `raw_cards`, ... (Postgres snapshot) | read by DP1 over JDBC | overwrite | no |
| `raw_card_authorizations` (Flink landing files) | the platform's own stream job | append | no |

## How it is wired

`init_lakefs.py` runs once: it imports the table into `main` without copying files and protects `main`, so only a
merge changes it. Each DP1 run then creates the branch `dp1_<ds>` from `main`, appends the day's export there, commits
the branch and runs the Great Expectations checks on it, such as "every `card_id` is a token". If every check passes,
`merge_to_main` moves `main` to the new commit in one step, and `publish_bronze` schedules DP2. If a check fails, the
run stops: `main` is unchanged, the branch stays for the source team, and DP2 does not start.

| File | What it does |
|---|---|
| [`docker-compose.yaml` L190-L216](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L190-L216) | Runs lakeFS 1.88 with objects in the SeaweedFS bucket `lakefs-data` and metadata in the volume `lakefs_data`; admin keys come from `infra/.env`. |
| [`infra/conf/spark/spark-defaults.conf` L19-L24](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/spark/spark-defaults.conf#L19-L24), [`infra/conf/hive/hive-site.xml` L14-L17](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/hive/hive-site.xml#L14-L17) | Send `s3a://bronze/<branch>/...` from Spark and the metastore to the lakeFS S3 gateway; every other bucket stays on SeaweedFS. |
| [`infra/init_lakefs.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/init_lakefs.py) | Runs once: creates the repository `bronze`, imports the table into `main`, protects `main` and points the metastore table at `s3a://bronze/main/raw_transactions`, so silver and dbt keep the table name. |
| [`infra/conf/trino/catalog/lakefs.properties`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/trino/catalog/lakefs.properties) | Trino reads the table as `lakefs.bronze.raw_transactions`; every other table stays in the catalog `delta`. |
| [`common.py` L184-L229](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L184-L229) | `create_branch`, `commit_branch` and `merge_to_main`, five lakeFS API calls in all. The commits record the Airflow run id and the validation results path. |
| [`dp1_source_to_bronze.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py) | Runs `ingest_exports` and `validate_dp1` on the branch (`--txn-root s3a://bronze/dp1_<ds>`) in the order ingest, commit, validate, merge, publish. |

`ingest_bronze.py` refuses to append an export to `main`: `--txn-root` must be a branch
([`pipelines/spark/ingest_bronze.py`
L130-L132](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L130-L132)).

OpenLineage sees the Spark write on the branch but not the merge, which is an API call. `spark-defaults.conf` drops
`dp1_<ds>/` from dataset names ([`spark-defaults.conf`
L42-L44](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/conf/spark/spark-defaults.conf#L42-L44)),
and the DP1 DAG declares the merge hop with `inlets` and `outlets`
([dp1_source_to_bronze.py L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py#L56)).
DataHub then shows the branch, the merge and the table as one lineage chain ([datahub.md](datahub.md)).

## The run of 2026-10-24, step by step

The runs load the business days 2026-11-04 to 2026-11-07 of the generated data. In steps 3 and 4, DP1's last task is
still `trigger_dp2`, which `publish_bronze` later replaced.

### 1. The table moves into lakeFS without a copy

`init_lakefs.py` imported the table into `main` in one commit without copying: 1,970 objects in 2 s
([`init_lakefs.py`
L50-L61](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/init_lakefs.py#L50-L61)). Spark and
Trino count the same 8,314,171 rows through `main` as through the old path. A direct write or commit on `main` gets
`403`:

![Git Bash: lakeFS lists each export_date object with its physical address, s3://lakehouse for imported exports and s3://lakefs-data for new ones; a direct upload and a direct commit on main are refused as a protected branch](../images/wap_zero_copy.png)

### 2. A good export is published

The run for business day 2026-11-04 appended the export of 2026-11-05 on `dp1_20261104`, passed 45 of 45 checks and
merged into `main`. The lakeFS tasks took under 0.2 s each; the run took about 4 minutes, almost all of it Spark.

### 3. A broken export is held on its branch

To test the checks, 20 of the 8,189 rows in the export of 2026-11-06 got the public test card number
4111 1111 1111 1111 in `card_id`. The run for 2026-11-05 committed it on `dp1_20261105`, the token check
([`pipelines/spark/validate.py`
L69-L70](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/validate.py#L69-L70))
failed, and `merge_to_main` and `trigger_dp2` never ran:

![Airflow: run 2026-11-05 of dp1_source_to_bronze, before trigger_dp2 was replaced by publish_bronze; create_branch, ingest_exports and commit_branch succeeded, validate_dp1 failed, merge_to_main and trigger_dp2 upstream_failed](../images/wap_airflow_blocked.png)

The validation results, the lakeFS diff and the branch's commit history show what was held:

![Git Bash: results.json of dp1 2026-11-05 read from SeaweedFS, success false, expect_column_values_to_match_regex on card_id with unexpected_count 20 of 8189](../images/wap_validation_fail.png)

![lakeFS Compare: main and dp1_20261105 differ by raw_transactions/_delta_log/ and raw_transactions/export_date=2026-11-06/](../images/wap_lakefs_compare.png)

![lakeFS Commits of dp1_20261105: DP1 load for 2026-11-05 on top of Publish DP1 2026-11-04 validated, DP1 load for 2026-11-04, the zero-copy import and Repository created](../images/wap_lakefs_branch_commits.png)

Spark reads both refs: `main` has no card number, and the branch has the 20, masked in the query:

![Git Bash: Spark SQL on s3a://bronze/main and s3a://bronze/dp1_20261105: main last export 2026-11-05 with 0 card numbers, the branch last export 2026-11-06 with 20, and three masked rows 411111******1111](../images/wap_main_vs_branch.png)

### 4. The corrected export is published

The source team delivers the export again (here, the original file put back), and the run restarts. `create_branch`
replaces the branch with a fresh one from `main`
([`common.py`
L204-L209](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L204-L209)),
and the run passes 45 of 45 checks, merges and starts DP2:

![Airflow: the rerun of 2026-11-05, before trigger_dp2 was replaced by publish_bronze; every task succeeded, merge_to_main and trigger_dp2 included](../images/wap_airflow_published.png)

The merge commit records the Airflow run and the validation results:

![lakeFS: commit ad9d05d0 Publish DP1 2026-11-05: validated, parents 762e91da and 69715bd2, metadata airflow_run_id manual__2026-11-05 and validation s3://lakehouse/_validation/dp1/ds=2026-11-05/results.json](../images/wap_lakefs_merge.png)

Trino then reads the corrected export on `main`: the export of 2026-11-06 is there, 8,330,664 rows, no card number:

![Git Bash: Trino on lakefs.bronze.raw_transactions, last export 2026-11-06, 8330664 rows, 0 card numbers](../images/wap_trino_main.png)

The rerun reused the blocked run's id, branch name and results path. The lakeFS tag `dp1_20261105_blocked` keeps the
blocked load readable:

```bash
docker exec spark-master /opt/spark/bin/spark-sql --master 'local[2]' -e "SELECT max(export_date), count_if(card_id NOT RLIKE '^card_[0-9a-f]{8}$') FROM delta.\`s3a://bronze/dp1_20261105_blocked/raw_transactions\`"
# 2026-11-06	20
```

### 5. The publish shows in DataHub (2026-10-25)

Before the lineage fix, each run left an orphan dataset named after its branch. The run of 2026-11-07 links the
repository's `bronze/raw_transactions` to the table through `merge_to_main`:

![DataHub lineage of bronze/raw_transactions in the lakeFS repository (16 columns): core-banking-export/transactions, then ingest_exports and its Spark job, then the repository dataset, then the hovered task merge_to_main of dp1_source_to_bronze, then bronze.raw_transactions](../images/datahub_lineage_bronze.png)

## How the result is judged

| Finding | Evidence |
|---|---|
| Readers never saw the bad rows. | After the failed run, `main` still pointed at `762e91da` with 0 card numbers, and DP2 never started. |
| Publishing is one step. | A reader sees the day before or the whole new export. |
| No write reaches `main` without the checks. | A direct upload and a direct commit get `403`. |
| The cost is small. | One more service, 536 MiB of the 8 GB Docker VM, and five API calls per run, well under a second. |

The runs do not test detection: the broken export is simulated and the check already existed in DP1. lakeFS changes
where the rows are while a check runs, so any other failed check (row count, nulls, schema) stops the export the same
way.

## Run it

Run `init_lakefs.py` once with the `core` and `batch` profiles up; after that, every DP1 run uses a branch. The lakeFS
UI and API are at http://127.0.0.1:8001, and [airflow.md](airflow.md#run-it) has the other Airflow commands.

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile batch --profile orch up -d --build
python infra/init_lakefs.py                                                     # repository, zero-copy import, main protected
docker exec airflow-scheduler airflow dags test dp1_source_to_bronze <ds>        # one DP1 run: branch, load, checks, merge
```

`<ds>` is the business day; the run reads the next day's export, `export_date=<ds+1>` in
`s3://core-banking-export/transactions/`.

## Gotchas

- Silver, DP2 and Trino fail on `bronze.raw_transactions` after the Docker volume `lakefs_data` is lost
  (`docker compose down -v`, a Docker Desktop reset), because exports appended through lakeFS have generated object
  names that only its metadata maps back. Fix: delete the leftover `s3://lakefs-data/bronze/` prefix and run
  [`init_lakefs.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/init_lakefs.py) again,
  which restores the table as imported, with exports up to 2026-11-04. Then rerun DP1 for every later business day;
  the export files are still in `core-banking-export`.
- Trino's `delta.bronze.raw_transactions` no longer works, because that catalog cannot reach the bucket `bronze`.
  Fix: use `lakefs.bronze.raw_transactions`.

## Limits

- DP1 overwrites the Postgres snapshot tables before the checks, so a failed check leaves their new version visible.
- `main` still reads the imported files in `s3://lakehouse/bronze/raw_transactions/`; deleting or `VACUUM`-ing that
  path breaks it.
- Deleted branches keep their objects: the 20 card numbers stay in `s3://lakefs-data` until lakeFS garbage collection
  runs, which this project does not set up, and the demo tag keeps them on purpose. A real incident needs garbage
  collection and no tag.
- A rerun overwrites the failed validation result; only the lakeFS commit keeps the failed data.
- Two branches appending to the same Delta table conflict on merge. DP1 runs one day at a time (`max_active_runs=1`,
  [`dp1_source_to_bronze.py`
  L47-L48](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py#L47-L48)),
  so only a manual load next to a run hits it.
- lakeFS runs as one server with no high availability; losing its volume breaks the table ([Gotchas](#gotchas)).
- The path pattern renames datasets only, so DataHub gets one more Spark job entity per DP1 run, named after its
  branch. Lineage still connects through the dataset.
