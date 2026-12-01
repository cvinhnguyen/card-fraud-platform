# Spark optimization

**Status:** done with limits; the fixes run in the Airflow DAGs of DP1 and DP2, the benchmarks by hand in
`spark-master`; dedup and schema counts measured on export data up to 2026-11-06.

Three problems in the bank's batch data would make the daily pipelines slow or wrong
([data_characteristics.md](../data-platform/data_characteristics.md)). The 10 biggest merchants get 70% of the
payments, so one Spark task does most of a join (join skew). Payments from 2024-07-01 carry two new columns (schema
evolution), and export re-runs send 2% of the rows twice (duplicates). A broadcast join cuts the skewed merchant join
from 51.2 s to 23.9 s. `mergeSchema` keeps the two columns that a plain read drops, and dedup removes a 2.00%
overcount of settled spend.

Code: [`pipelines/spark/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/spark) ·
[`pipelines/airflow/dags/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/airflow/dags)

| Problem | Before (baseline) | Fix | After |
|---|---|---|---|
| Merchant join skew | sort-merge join 51.2 s; the hot-key task runs 17.4 s | broadcast join with the small table | 23.9 s; slowest task 1.5 s ([Merchant join skew](#merchant-join-skew)) |
| Schema evolution | a plain read silently drops the two new columns, and the Delta append fails | `mergeSchema` on the read and the append | 14 columns, older rows NULL ([Schema evolution](#schema-evolution)) |
| Duplicates | 8,330,664 rows for 8,167,316 ids; settled spend 2.00% too high | latest `created_ts` per `transaction_id`, MERGE into silver | one row per id ([Duplicates](#duplicates)) |

In the baseline join, one hot-key task runs for most of the stage while the other 7 cores sit idle:

![Baseline join stage, Spark event timeline: 200 tasks, one hot-key task runs for most of the 17 s stage while the others take a fraction of a second](../images/skew_baseline_timeline.png)

## Merchant join skew

[`pipelines/spark/skew_join.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py)
runs `stg_transactions JOIN merchants ON merchant_id` in four ways: sort-merge baseline, salting, AQE (adaptive
query execution) and broadcast. The biggest merchant has 23.9% of the rows. The benchmark runs by hand on 1 worker
(8 cores, 2 GB executor) with the data unioned 4 times (32M rows)
([`pipelines/spark/skew_join.py` L133-L136](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py#L133-L136)).
The benchmark writes to the `noop` sink, which writes nothing.
Each time is the median of 3 runs after a warm-up; task numbers come from the slowest stage.
[scale_100g.md](scale_100g.md) repeats this benchmark and the dedup at 100 GB.

| Method | What changes | Median (s) | Runs (s) | Slowest task | Median task |
|---|---|---:|---|---:|---:|
| baseline | sort-merge join, AQE off, broadcast off | 51.2 | 53.5, 51.2, 48.9 | 17.4 s | 0.15 s |
| salting | random salt 0..31, merchants copied 32 times | 45.5 | 45.8, 45.5, 44.8 | 2.2 s | 1.80 s |
| AQE skew join | `spark.sql.adaptive.enabled`, skew threshold 8 MB | 38.0 | 35.8, 38.0, 38.6 | 2.1 s | 1.68 s |
| broadcast | merchants sent to every executor | 23.9 | 24.1, 23.2, 23.9 | 1.5 s | 1.35 s |

Salting, AQE and broadcast remove the skew. Broadcast's 23.9 s is roughly the cost of reading the data. The join
itself costs about 27 s in the baseline, 14 s with AQE and almost nothing with broadcast.

The methods differ only in these settings and the join call
([`pipelines/spark/skew_join.py` L38-L60](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py#L38-L60)):

```python
def configure(spark: SparkSession, method: str) -> None:
    """Session settings per method; everything else is identical across runs."""
    conf = {
        "spark.sql.adaptive.enabled": method == "aqe",
        "spark.sql.autoBroadcastJoinThreshold": -1,            # no automatic broadcast: it would hide the skew
        "spark.sql.adaptive.autoBroadcastJoinThreshold": -1,
        "spark.sql.adaptive.skewJoin.enabled": True,
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": SKEW_THRESHOLD,
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": ADVISORY or SKEW_THRESHOLD,
    }
    for k, v in conf.items():
        spark.conf.set(k, str(v).lower() if isinstance(v, bool) else str(v))


def join(txn: DataFrame, merchants: DataFrame, method: str) -> DataFrame:
    """transactions JOIN merchants on merchant_id with one of the four methods."""
    if method == "salting":
        txn = txn.withColumn("salt", (F.rand(7) * SALTS).cast("int"))
        merchants = merchants.crossJoin(txn.sparkSession.range(SALTS).withColumnRenamed("id", "salt"))
        return txn.join(merchants, ["merchant_id", "salt"]).drop("salt")
    if method == "broadcast":
        return txn.join(F.broadcast(merchants), "merchant_id")
    return txn.join(merchants, "merchant_id")
```

### Baseline: one task reads the hot key

The shuffle partition with the biggest merchant reads 451 MB (7.7M rows) and runs 17.4 s against a 0.15 s median.
The timeline at the top comes from an earlier run with the same pattern. There, the slowest task runs 16 s, reads
452.8 MiB and spills 2.4 GiB; the median runs 0.1 s on 3.5 MiB:

![Baseline join stage, task metrics: max 16 s, 452.8 MiB read and 2.4 GiB spilled; median 0.1 s and 3.5 MiB read](../images/skew_baseline_metrics.png)

### AQE: the hot partition is split at run time

AQE splits the oversized partitions into 325 tasks instead of 200. The slowest join task runs 0.5 s and nothing
spills.

![AQE join stage, Spark event timeline: 325 tasks of similar length, stage duration 8 s](../images/skew_aqe_timeline.png)

The slowest task reads 17.3 MiB; the median runs 0.2 s on 6.7 MiB:

![AQE join stage, task metrics: max 0.5 s and 17.3 MiB read, median 0.2 s and 6.7 MiB read, no spill](../images/skew_aqe_metrics.png)

### Skew level sweep

A skewed task costs wall time only when the hot partition exceeds the fair share (total / cores), which is 12.5% on
8 cores. `--top-shares 0.3,0.6,0.8` re-assigns `merchant_id` so the top 10 merchants get 30%, 60% or 80% of the rows.
Each top merchant keeps that share of its own rows, and moved rows are spread evenly over the 10
([`pipelines/spark/skew_join.py` L82-L89](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py#L82-L89)).
Compare methods within a row, because the re-assignment changes the plan. Times are medians of 3 runs in seconds.

| Top-10 share | Biggest merchant | Baseline | Salting | AQE | Broadcast | Baseline slowest task |
|---|---:|---:|---:|---:|---:|---:|
| 30% | 8.1% | 44.4 | 44.4 | 38.7 | 19.3 | 9.2 s |
| 60% | 16.1% | 45.9 | 41.7 | 37.7 | 19.9 | 15.8 s |
| 80% | 21.5% | 48.6 | 42.4 | 38.1 | 18.7 | 19.4 s |
| 70% (as generated, no re-assignment) | 23.9% | 51.2 | 45.5 | 38.0 | 23.9 | 17.4 s |

- At 30%, the biggest key (8.1%) is below the fair share (12.5%), so salting gains nothing. AQE is still 5.7 s
  faster.
- From 60%, the baseline grows by 1.5 to 2.7 s per step, while AQE stays between 37.7 and 38.7 s.
- Broadcast does not depend on skew, because the transactions are never shuffled.

### Which fix, in which order

1. Broadcast when one side is small. `merchants` (5.2k rows) is below Spark's 10 MB auto-broadcast threshold, so
   Spark broadcasts it by default.
2. Use AQE for large-to-large joins.
3. Use salting only where AQE cannot help: skew inside an aggregation or a window, or join types AQE does not split
   (full outer). Salting costs code, an extra shuffle column and a copy of the other side per salt bucket.

## Schema evolution

Core banking added the two columns from 2024-07-01. A day's export is dated the next day, so export files up to
2024-07-01 have 12 columns and later ones have 14:

| Export files | Columns |
|---|---|
| up to 2024-07-01 | 12 base columns, from `transaction_id` to `export_date` |
| after 2024-07-01 | the same 12 + `auth_method`, `three_ds_version` |

### Baseline: the columns vanish on read, or the append fails

[`pipelines/spark/schema_evolution_read.py` L19-L24](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/schema_evolution_read.py#L19-L24)
reads every export file of 2026-10-25 at once, without and with `mergeSchema`:

| Read | Columns | Rows | Rows with `auth_method` |
|---|---:|---:|---:|
| without `mergeSchema` (before) | 12 (auth columns missing) | 8,445,032 | 0 |
| with `mergeSchema` (after) | 14 | 8,445,032 | 6,989,616 |

Without `mergeSchema`, Spark takes the schema of the oldest file, so the two columns vanish without an error:

![schema_evolution_read.py: without mergeSchema 12 columns and 0 rows with auth_method, with mergeSchema 14 columns and 6,989,616](../images/spark_schema_read.png)

On write, Delta enforces the table schema. These appends ran at the first load, before the table moved into lakeFS
([spark_jobs.md](../data-platform/spark_jobs.md#incremental-load)):

| Step | Command | Result |
|---|---|---|
| 1 | `--until 2024-07-01` | +182 export dates, 1,455,416 rows, no auth columns (82 s) |
| 2 | `--until 2024-07-02 --no-merge-schema` | fails: `[DELTA_METADATA_MISMATCH] A schema mismatch detected when writing to the Delta table`, nothing written |
| 3 | no flags (`mergeSchema` on read and write) | +837 export dates, 8,159,516 rows in total (132 s) |

Step 2's failure is the safe default: a changed source schema cannot silently corrupt the table. The screenshot
reruns step 2 on a scratch path (`--txn-root s3a://lakehouse/tmp/schema_demo`).

![Baseline: appending 2024-07-02 without mergeSchema fails with DELTA_METADATA_MISMATCH; the table schema has no auth columns, the data schema has both](../images/spark_schema_fail.png)

### Fix: `mergeSchema` on the read and on the Delta append

DP1 reads only the new export folders, with `mergeSchema` on both sides
([`pipelines/spark/ingest_bronze.py` L93-L98](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L93-L98)):

```python
    df = (spark.read.options(basePath=EXPORTS, mergeSchema=str(merge_schema).lower())
          .parquet(*[f"{EXPORTS}/export_date={d}" for d in new])
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source", F.col("_metadata.file_path")))
    save(df.repartition("export_date"), "raw_transactions", "append",
         partition_by="export_date", root=root, mergeSchema=str(merge_schema).lower())
```

The table gains the two columns once, and older rows keep NULL:

![Fix: with mergeSchema the 2024-07-02 append succeeds; 0 rows with auth_method up to 2024-07-01, 7,869 of 7,869 on 2024-07-02](../images/spark_schema_merge.png)

In the real table (export dates up to 2026-11-06), Trino shows the same split:

| Export date | Rows | With `auth_method` |
|---|---:|---:|
| up to 2024-07-01 | 1,455,416 | 0 |
| after 2024-07-01 | 6,875,248 | 6,875,248 |

DP2 maps the NULLs to `unknown_pre_regulation` (1,426,881 rows in silver), so a NULL never reads as "no
authentication"
([`pipelines/spark/build_silver.py` L60](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L60)):

![Trino: bronze rows after 2024-07-01 all have auth_method, rows before have none; silver has 1,426,881 rows unknown_pre_regulation](../images/spark_schema_trino.png)

## Duplicates

An export re-run after a timeout sends 2% of the rows twice, with the same `transaction_id` and a later `created_ts`.

### Baseline: the settled spend is overcounted

Counts from `spark-sql`, up to export date 2026-11-06, show the overcount:

| Measure | Bronze (before) | Silver (after) |
|---|---:|---:|
| Rows | 8,330,664 | 8,167,316 |
| Distinct `transaction_id` | 8,167,316 | 8,167,316 |
| Settled spend (VND) | 3,697,581,455,000 | 3,624,992,633,000 |

Three ids of the 2026-11-06 export appear twice:

![Before: bronze has 8,330,664 rows for 8,167,316 ids; three ids of export 2026-11-06 appear twice with different created_ts](../images/spark_dup_bronze.png)

### Fix: keep the latest `created_ts`, MERGE on `transaction_id`

[`pipelines/spark/build_silver.py` L58-L59](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L58-L59)
keeps the latest `created_ts` per `transaction_id` with `row_number()`, then MERGEs into `silver.stg_transactions`.
Only a later `created_ts` replaces a row, so re-runs cannot double count
([`pipelines/spark/build_silver.py` L83-L91](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L83-L91)):

```python
    if not exists:
        save(clean.repartition("txn_date"), "stg_transactions", "txn_date")
    else:   # a later export may repeat an id: keep the row with the newest created_ts
        first_day = clean.agg(F.min("txn_date")).first()[0]
        (DeltaTable.forName(spark, table).alias("t")
         .merge(clean.alias("s"), f"t.txn_date >= '{first_day}' AND t.transaction_id = s.transaction_id")
         .whenMatchedUpdateAll(condition="s.created_ts > t.created_ts")
         .whenNotMatchedInsertAll()
         .execute())
```

After the fix, the three ids appear once each
([spark_jobs.md](../data-platform/spark_jobs.md#before--after-full-build-146-s) has the full build):

![After: silver has 8,167,316 rows for 8,167,316 ids; each of the three ids once, with its latest created_ts](../images/spark_dup_silver.png)

## In the Airflow pipeline

Two Layer 1 pipelines ([architecture.md](../architecture.md#layer-1-the-data-platform-top-band)) run the fixes:
DP1 (sources to bronze) and DP2 (bronze to silver and gold). Every Spark job is an Airflow task made by
`spark_job()` in
[`pipelines/airflow/dags/common.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py):
a `SparkSubmitOperator` in the pool `spark`. The pool has 1 slot, so applications queue instead of fighting for the
3 GB worker, and every job gets the same `SPARK_CONF`
([`pipelines/airflow/dags/common.py` L105-L112](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py#L105-L112)).
Great Expectations validates each zone before the next DAG reads it:

| Fix | DAG and task | What the task runs | Checked by |
|---|---|---|---|
| Schema evolution | `dp1_source_to_bronze.ingest_exports` | `ingest_bronze.py --part exports` with `mergeSchema`, on the run's branch | `validate_dp1`, before `merge_to_main` |
| Duplicates | `dp2_bronze_to_silver.build_silver` | `build_silver.py`: dedup and MERGE | `validate_dp2_silver`: row count = distinct ids, `transaction_id` unique ([`pipelines/spark/validate.py` L89-L91](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/validate.py#L89-L91)) |
| Skew (join with a small table) | `build_silver` and `build_labels` | broadcast joins with the province mapping ([`pipelines/spark/build_silver.py` L30](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L30)) and the card owner table ([`pipelines/spark/build_labels.py` L61](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_labels.py#L61)); AQE stays on | `validate_dp2_silver`, `validate_dp2_gold` |

### DP1

The export append waits for the sensor and the run's lakeFS branch. Only a run that passes `validate_dp1` is
merged into `main`; then `publish_bronze` emits `lakehouse://bronze`, which schedules DP2
([`pipelines/airflow/dags/dp1_source_to_bronze.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py)):

```python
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
```

The run of 2026-11-08 shows this order; [novel_lakefs_wap.md](../data-platform/novel_lakefs_wap.md) covers the lakeFS
tasks:

![Airflow graph of dp1_source_to_bronze, run of 2026-11-08: wait_for_export and create_branch gate ingest_exports; snapshot_core_banking, ingest_stream_landing and ingest_exports then commit_branch run before validate_dp1, merge_to_main and publish_bronze, all success](../images/airflow_dp1_graph.png)

### DP2

DP2 is two DAGs. `dp2_bronze_to_silver` runs `build_silver`, `validate_dp2_silver` and `publish_silver`
([`pipelines/airflow/dags/dp2_bronze_to_silver.py` L27-L30](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_bronze_to_silver.py#L27-L30)).
`dp2_silver_to_gold` runs on the silver event and builds gold with dbt and the labels in parallel. A dbt run is a
Spark application like the others, so it takes the pool `spark` too
([`pipelines/airflow/dags/dp2_silver_to_gold.py` L38-L48](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp2_silver_to_gold.py#L38-L48)).
The run of 2026-11-12 shows dbt and the labels in parallel, then `validate_dp2_gold` and `publish_gold`:

![Airflow graph of dp2_silver_to_gold, run of 2026-11-12: started by lakehouse://silver/, dbt_build with dbt_docs and build_labels in parallel, validate_dp2_gold, publish_gold](../images/airflow_dp2_graph.png)

[airflow.md](../data-platform/airflow.md) shows a failed check stopping the pipeline and a backfill of 4 days.

## Run it

Run these from the repo root with the `batch` profile up. Stop `spark-thrift` first if the `dbt` profile is up:

```bash
# Merchant join skew: 4 methods on the data unioned 4 times, then the skew level sweep
docker compose -f infra/docker-compose.yaml stop spark-thrift      # it holds worker cores
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/skew_join.py --replicate 4
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/skew_join.py --replicate 4 --top-shares 0.3,0.6,0.8

# Schema evolution: the read without and with mergeSchema, then the append steps on a scratch path
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/schema_evolution_read.py
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part exports --txn-root s3a://lakehouse/tmp/schema_demo --until 2024-07-01
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part exports --txn-root s3a://lakehouse/tmp/schema_demo --until 2024-07-02 --no-merge-schema
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part exports --txn-root s3a://lakehouse/tmp/schema_demo --until 2024-07-02

# Duplicates: dedup + MERGE into silver
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_silver.py
```

## Gotchas

- On 4 cores the skew barely showed, because the 24% hot key was about one core's 25% share. Run the benchmark on
  8 cores, where the fair share is 12.5% and the 24% key takes twice as long as everything else.
- AQE's default skew threshold (256 MB and 5 times the median) targets big data, so at 1 GB the benchmark drops it
  to 8 MB
  ([`pipelines/spark/skew_join.py` L31](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py#L31)).
  At 100 GB the defaults apply.

## Limits

- The pipeline's `build_silver.py` still sorts every row in its dedup window. At 100 GB, a probe estimated about
  4 days (Docker disk on a USB HDD). The variant in [scale_100g.md](scale_100g.md#dedup-at-scale) windows only the 2%
  duplicated ids, in batches of export dates.
