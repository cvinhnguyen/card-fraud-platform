# The 100 GB run

**Status:** done with limits; the generator runs on the host and the benchmarks inside `spark-master` (compose profile
`batch`); the broadcast join was last measured on 2026-10-19.

The course asks for at least 100 GB of offline source data, because a skewed join or dedup that takes seconds on 1 GB
can fail or crawl at bank scale. At 100 GB (4.05 billion transactions) the sort-merge merchant join runs out of
memory, while a broadcast join takes 48 min, adaptive query execution (AQE) 113 min and salting 151 min. Batched dedup
that broadcasts the duplicated ids would take about 2.4 hours, extrapolated from 20 dates. The results back broadcast
joins in DP2 and a dedup per export date.

Code: [`generator/generate_scale.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/generate_scale.py) · [`pipelines/spark/scale_100g.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/scale_100g.py) · [`pipelines/spark/scale_dedup.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/scale_dedup.py)

On 2026-10-19 the broadcast join run scanned 10,190 files (101.7 GiB) and joined the 20,200 merchants without
shuffling the big side:

![History Server, query 1 of p9_scale_skew on 2026-10-19, 48 min: Scan parquet 10,190 files, 101.7 GiB, 4,131,056,674 rows, 1,019 partitions, BroadcastHashJoin with 20,200 merchants](../images/scale_skew_scan_100g.png)

## The 100 GB dataset

The dataset is a second output of the Layer 1 generator
([architecture.md](../architecture.md#layer-1-the-data-platform-top-band)); everything else uses the ~1 GB dataset.
[`generator/generate_scale.py` L79-L94](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/generate_scale.py#L79-L94)
calls `gen_day` from
[`generator/generate.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/generate.py)
in parallel, once per day and chunk, and writes the export straight to `s3://core-banking-export/scale_100g/`.

| | 1 GB dataset | 100 GB dataset |
|---|---|---|
| Generator | `generator/generate.py` (one process) | `generator/generate_scale.py` (parallel) |
| Where | Postgres `core_banking` + `s3://core-banking-export/transactions/` | `s3://core-banking-export/scale_100g/transactions/` + `merchants.parquet` |
| Transactions | 8.0M (+2% duplicates) | 4.05B (+2% duplicates) |
| Customers / cards / merchants | 100k / 130k / 5.2k | 2M / 2.6M / 20.2k |
| Silver | `silver.stg_transactions` | none (raw export, 20-date slice for the dedup) |

Both datasets have the same problems ([data characteristics](../data-platform/data_characteristics.md)), such as
merchant skew: the top 10 merchants hold 70% of rows. The export was deleted to free the disk, so the evidence comes
from the Spark History Server (profile `batch`, port 18080). It lists three skew runs (3.7 h, 3.6 h and 2.7 h) and
nine dedup runs:

![Spark History Server, apps filtered on p9_scale: three p9_scale_skew runs of 3.7 h, 3.6 h and 2.7 h and nine p9_scale_dedup runs of 2.5 to 5.2 min](../images/scale_history_runs.png)

## Skew join benchmark

[`pipelines/spark/scale_100g.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/scale_100g.py)
runs the merchant join benchmark of [spark_optimization.md](spark_optimization.md#merchant-join-skew) on the 100 GB
export, four ways.

### Why the raw export and two columns

Building silver first was too slow: a probe on ~1% of the data took about an hour on the USB HDD, so the full run
would take about 4 days. The benchmark reads only `merchant_id` + `amount_vnd` from the raw export, where the 2%
duplicates do not change which merchant is hot.

The job reuses the 1 GB code
([`pipelines/spark/skew_join.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py))
with Spark's AQE defaults ([`pipelines/spark/scale_100g.py` L30-L39](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/scale_100g.py#L30-L39)):

```python
    spark = SparkSession.builder.appName("p9_scale_skew").getOrCreate()
    txn = spark.read.parquet(f"{SRC}/transactions").select("merchant_id", "amount_vnd")
    merchants = spark.read.parquet(f"{SRC}/merchants.parquet").select("merchant_id", "merchant_name", "mcc").cache()
    merchants.count()
    if not args.no_stats:
        skew_join.TOP = [r.merchant_id for r in txn.groupBy("merchant_id").count().orderBy(F.desc("count"))
                         .limit(skew_join.TOP_N).collect()]
    # Spark's own AQE defaults at this size (skew threshold 256 MB, target partition 64 MB)
    skew_join.RUNS, skew_join.WARMUP, skew_join.SKEW_THRESHOLD, skew_join.ADVISORY = 1, False, "256m", "64m"
    skew_join.bench(spark, txn, merchants, "100 GB raw export", args.methods, stats=not args.no_stats)
```

### Join results

The biggest merchant has 23.9% of the 4,131,056,674 rows. The job used one executor (8 cores, 2 GB heap) and one run
per method.

| Method | Wall time | Slowest task | Median task | Biggest shuffle read | Note |
|---|---:|---:|---:|---:|---|
| baseline (sort-merge, AQE off) | did not finish | | | | `OutOfMemoryError: Java heap space` after 106 min |
| salting (32 buckets) | 9,060 s (151 min) | 377 s | 16 s | 181 MB | hot keys spread over 32 tasks |
| AQE (Spark defaults: skew 256 MB, target 64 MB) | 6,784 s (113 min) | 477 s | 94 s | 81 MB | hot partitions split |
| broadcast | 2,866 s (48 min) | 26 s | 20 s | 0 (no shuffle) | the scan is the whole cost |

- The baseline fails because one task must sort the hot merchant's ~990M rows alone.
- Broadcast wins whenever the small side fits in memory, because nothing shuffles.
- AQE needs no code change and nothing runs out of memory, though the slowest task is still 5x the median.
- Salting costs the most: a salt column on every row and 32 copies of the merchant table.

The 1 GB benchmark ([spark_optimization.md](spark_optimization.md)) gives the same order.

### Evidence from the History Server

In the baseline's reduce stage, one task read 506.1 MiB (197,930,153 records) in 10 min, while the median task read
2.1 MiB (389,471 records) in 7 s:

![History Server, stage 23 of the baseline: 42 min, spill 46.1 GiB; median task 7 s and 2.1 MiB / 389,471 records, max 10 min and 506.1 MiB / 197,930,153 records](../images/scale_skew_baseline_stage.png)

The REST API shows one task failing with `java.lang.OutOfMemoryError: Java heap space` and 94 more rejected:

![Git Bash: History Server API for job 13, baseline-1, FAILED after 20:33:11 to 22:19:29; failed tasks: 1 OutOfMemoryError Java heap space, 94 RejectedExecutionException; the OOM task index 1263, duration 541020 ms](../images/scale_skew_baseline_oom.png)

The second run measured salting at 2.5 h. Its AQE job failed after 8.6 min, and broadcast after it
([Gotchas](#gotchas)):

![History Server, second p9_scale_skew run: job 5 salting-1 2.5 h succeeded; failed jobs aqe-1 after 8.6 min (9 failed tasks) and broadcast-1](../images/scale_skew_salting.png)

The third run measured broadcast (48 min) and AQE (59 + 54 min, the second job with 218 tasks):

![History Server, third p9_scale_skew run: broadcast-1 job 6 48 min; aqe-1 jobs 8 and 9, 59 min and 54 min, the second with 218 tasks](../images/scale_skew_broadcast_aqe.png)

## Dedup at scale

[`pipelines/spark/scale_dedup.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/scale_dedup.py)
runs the silver dedup of DP2 ([spark_jobs.md](../data-platform/spark_jobs.md)) on a slice of the 100 GB dataset and
writes `s3a://lakehouse/scale_100g/stg_transactions`. Like
[`pipelines/spark/build_silver.py` L58-L59](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L58-L59),
it keeps the latest `created_ts` per `transaction_id`.

### The 20-date slice

The full 100 GB plus its silver copy (~190 GB) does not fit the free disk. The slice takes every 51st day: 20 export
dates over 2024-2026 with 81,072,211 rows (2.0 GiB). Its files equal those days of the full run, because each
day and chunk has its own random stream
([`generator/generate_scale.py` L83](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/generate_scale.py#L83)).

### What is compared

| Choice | Options | How it works |
|---|---|---|
| Scope | global, batched | Global runs all dates in one job. Batched runs a few export dates per job and appends them to one Delta table ([`pipelines/spark/scale_dedup.py` L82-L86](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/scale_dedup.py#L82-L86)). |
| Method | window, broadcast | Window sorts every row by `transaction_id` with `row_number()`. Broadcast runs the window on the 2% duplicated ids only. |

Batching is correct because both copies of a duplicate share an `export_date`, and DP2's MERGE catches an id that a
later export repeats
([`pipelines/spark/build_silver.py` L83-L91](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L83-L91)).

The two methods
([`pipelines/spark/scale_dedup.py` L39-L48](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/scale_dedup.py#L39-L48)):

```python
def latest(raw, method: str):
    """One row per transaction_id, the one with the latest created_ts."""
    if method == "window":
        w = Window.partitionBy("transaction_id").orderBy(F.col("created_ts").desc())
        return raw.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    # broadcast: only 2% of the ids are duplicated. Find them from the id column alone (column pruning), pass the
    # other rows through a broadcast anti join (no shuffle, no sort) and run the window on the duplicated rows only.
    dup = F.broadcast(raw.groupBy("transaction_id").count().where("count > 1").select("transaction_id"))
    return (raw.join(dup, "transaction_id", "left_anti")
            .unionByName(latest(raw.join(dup, "transaction_id", "left_semi"), "window")))
```

### Dedup results

Every run wrote the same 79,482,558 rows with the same checksum. Each variant ran once on one 2 GB executor with 8
cores and the Docker disk on the SSD. Global broadcast is the fastest (180 s, 9.0 s per date), and broadcast in
batches of 2 dates spills the least (0.4 / 0.0 GB).

| Method | Scope | AQE partition target | Time (20 dates) | Per date | Spill (memory / disk) |
|---|---|---:|---:|---:|---:|
| window | global | 64 MB (default) | 249 s | 12.5 s | 34.3 / 5.6 GB |
| window | batched, 2 dates | 64 MB (default) | 237 s | 11.9 s | 18.8 / 3.1 GB |
| window | global | 16 MB | 216 s | 10.8 s | 17.6 / 2.8 GB |
| window | batched, 2 dates | 16 MB | 233 s | 11.7 s | 9.4 / 1.5 GB |
| broadcast | global | 16 MB | 180 s | 9.0 s | 16.5 / 0.3 GB |
| broadcast | batched, 2 dates | 16 MB | 201 s | 10.0 s | 0.4 / 0.0 GB |
| broadcast | batched, 5 dates | 16 MB | 200 s | 10.0 s | 16.1 / 0.3 GB |

- The disk mattered most: the window job took 4.2 min for 20 dates on the SSD, against about an hour for 10 dates
  on the USB HDD.
- A 16 MB AQE target halves the spill and makes the global window job 13% faster.
- Broadcast is 28% faster than the default window job, because its only shuffle finds the duplicated ids.
- With the 16 MB target, global is faster than batched on the 2 GB slice: 216 s against 233 s for window, 180 s
  against 201 s for broadcast. Each batch pays for its own jobs and commit. At 100 GB, though, ~81M duplicated ids
  are too many to broadcast to a 2 GB executor, so only batching scales.
- Batched broadcast barely spills, and its time grows linearly: about 31 s fixed plus 8.5 s per date.

For the whole 100 GB (1,019 export dates), that gives roughly 2.4 hours on this machine, against ~4 days estimated from
the HDD probe.

The default window job ran 4.0 min and spilled 16.3 GiB and 15.6 GiB in its two sorts:

![History Server, window dedup global with the default target, 4.0 min: Scan 200 files, 2042 MiB, 81,072,211 rows; Sort spill 16.3 GiB and 15.6 GiB; WindowGroupLimit 79,482,558 rows](../images/scale_dedup_window_spill.png)

## Run it

From the repo root:

```bash
# 100 GB dataset (host, core profile up)
python generator/generate_scale.py --transactions 4050000000 --customers 2000000 --merchants 20000 --workers 5

# Skew join benchmark (batch profile up, nothing else running on the worker)
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit \
    --conf spark.sql.shuffle.partitions=2000 --conf spark.io.compression.codec=zstd \
    --conf spark.cleaner.periodicGC.interval=5min /opt/jobs/scale_100g.py

# Dedup at scale: the 20-date slice, then one variant (--method window|broadcast, --batch-days 0 = global)
python generator/generate_scale.py --transactions 4050000000 --every 51 --workers 3
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit \
    --conf spark.io.compression.codec=zstd --conf spark.sql.adaptive.advisoryPartitionSizeInBytes=16m \
    /opt/jobs/scale_dedup.py --method broadcast --batch-days 2
```

## Gotchas

- The first AQE run ran out of memory after 67 min. `skew_join.configure` set the target partition size equal to the
  skew threshold
  ([`pipelines/spark/skew_join.py` L46](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py#L46)).
  That is fine at 1 GB (8 MB), but at 100 GB every task aimed at 256 MB. The results use Spark's default 64 MB.

## Limits

- Each skew method ran once, so only large differences count.
- The 2.4 hours for a full 100 GB dedup is extrapolated from 20 dates.
