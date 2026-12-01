# Spark jobs

**Status:** done; [Airflow](airflow.md) runs the jobs in DP1, DP2 and DP3 on the `spark-master` of profile `batch`;
row counts from the 2026-10-17 run on 1 GB, features from the 2026-11-12 run.

The Spark jobs of Layer 1 (data platform) turn source data into clean tables and features, one lakehouse zone at a
time. They handle duplicate exports, renamed provinces, added columns and late fraud labels. After dedup, silver holds
one row per transaction (7,999,526); without it, settled spend is 2.00% too high. By raw province name, Ho Chi Minh
City (HCMC) spend jumps 28% in July 2025, when old province names are relabeled. By `txn_unit` (one of the 34
units), the series is flat.

Code: [`pipelines/spark/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/spark) ·
[`pipelines/dbt/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/dbt)

![Ho Chi Minh City settled spend per month in billion VND: the raw-name line jumps 28% in July 2025 when old province names are relabeled on 2025-07-01, the unit line stays flat](../images/hcmc_spend.svg)

## Jobs and zones

The jobs are the batch row and the B arrows of Layer 1 in
[architecture.md](../architecture.md#layer-1-the-data-platform-top-band)
([numbered arrows](../architecture.md#numbered-arrows)). Each job reads one zone and writes the next:

| Pipeline | Job | Reads | Writes |
|---|---|---|---|
| DP1, ingest to bronze (DAG `dp1_source_to_bronze`) | `ingest_bronze.py` | Postgres `core_banking`, the nightly export, Flink's landing files | `bronze.raw_*` |
| DP2, bronze to silver (DAG `dp2_bronze_to_silver`) | `build_silver.py` | bronze | `silver.stg_*` |
| DP2, silver to gold (DAG `dp2_silver_to_gold`) | dbt (`pipelines/dbt/`) | silver and small bronze tables | gold `dim_*` and `fact_*` |
| DP2, silver to gold | `build_labels.py` | `silver.stg_transactions`, bronze disputes | `gold.label_transaction` |
| DP3, gold to features (DAG `dp3_gold_to_features`) | `build_features.py` | `gold.fact_transaction`, bronze disputes | `gold.feat_card_txn_stats_daily` |

The jobs run in the `spark-master` container of the compose profile `batch`. The stack is Spark 4.1.3 standalone
(1 master, 1 worker with 8 cores and 3 GB), Delta Lake 4.4.1, Hive Metastore 3.1.3 and Trino 484.

The jobs write Delta tables `bronze.*`, `silver.*` and `gold.*` under `s3a://lakehouse/`, except
`bronze.raw_transactions`, which lives in the lakeFS repository `bronze` ([novel_lakefs_wap.md](novel_lakefs_wap.md)).
Trino and analysts read every zone; Layer 2 reads the labels and features
([ml_training.md](../ml-platform/ml_training.md), [feature_store.md](../ml-platform/feature_store.md)).
[Append-only data loads incrementally](#incremental-load) and snapshots are rewritten whole, so a re-run never writes
anything twice.

## DP1: source to bronze

[`pipelines/spark/ingest_bronze.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py)
loads three sources: Postgres `core_banking` over JDBC, the nightly export and Flink's landing files. Bronze keeps
them as they arrived and adds `_ingested_at` and `_source` to every row, so later steps can be rebuilt:

| Source | Bronze table | Load |
|---|---|---|
| Postgres `core_banking.<table>` (6 tables) | `bronze.raw_<table>` | full snapshot, overwrite |
| `s3a://core-banking-export/transactions/export_date=*/` | `bronze.raw_transactions`, partitioned by `export_date`, in lakeFS | new export dates on a lakeFS branch, merged once validated |
| `s3a://lakehouse/landing/card_authorizations/` (Flink's landing files) | `bronze.raw_card_authorizations`, partitioned by `auth_date` | file stream (`availableNow`) of new files |

`save` registers each table once in the Hive Metastore but skips run-branch writes, so silver and Trino read lakeFS
`main` only
([`ingest_bronze.py` L44-L55](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L44-L55)).
The run of 2026-10-17 on 1 GB of data loaded these rows:

| Table | Rows |
|---|---:|
| raw_transactions (1,019 export dates) | 8,159,516 |
| raw_customers | 193,207 |
| raw_cards | 130,120 |
| raw_accounts | 100,000 |
| raw_disputes | 31,364 |
| raw_merchants | 5,200 |
| raw_ref_province_mapping | 63 |

### Incremental load

The exports part reads only export folders newer than the newest `export_date` already loaded. On a run branch, that
is the newest published export. `--until YYYY-MM-DD` stops at a given date. Export files up to 2024-07-01 lack
`auth_method` and `three_ds_version`, so the append sets `mergeSchema` on the read and the write
([`ingest_bronze.py` L80-L100](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L80-L100)):

```python
def ingest_exports(spark: SparkSession, until: str | None, merge_schema: bool, root: str = TXN_MAIN) -> None:
    """Append the export dates after the newest one already in bronze (and up to `until`) to <root>/raw_transactions:
    lakeFS main, or the run's branch in DP1."""
    table, path = "bronze.raw_transactions", f"{root}/raw_transactions"
    try:
        done = str(spark.read.format("delta").load(path).agg(F.max("export_date")).first()[0] or "")   # empty table: ""
    except AnalysisException:   # first load: no table there yet
        done = ""
    new = [d for d in export_dates(spark) if d > done and (until is None or d <= until)]
    if not new:
        print(f"{table}: nothing new after {done}")
        return
    # Read only the new folders: files up to 2024-07-01 have no auth_method / three_ds_version columns.
    df = (spark.read.options(basePath=EXPORTS, mergeSchema=str(merge_schema).lower())
          .parquet(*[f"{EXPORTS}/export_date={d}" for d in new])
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source", F.col("_metadata.file_path")))
    save(df.repartition("export_date"), "raw_transactions", "append",
         partition_by="export_date", root=root, mergeSchema=str(merge_schema).lower())
    total = spark.read.format("delta").load(path).count()
    print(f"{table} at {root}: +{len(new)} export dates ({new[0]} .. {new[-1]}), {total:,} rows total")
```

[spark_optimization.md](../performance/spark_optimization.md#schema-evolution) shows the failure without
`mergeSchema` and the fix.

`--txn-root` sets where the append goes:

| `--txn-root` | When |
|---|---|
| `s3a://bronze/dp1_<YYYYMMDD>` | the Airflow DAG, which appends on the branch, validates it and merges it into `main` ([`pipelines/airflow/dags/dp1_source_to_bronze.py` L38-L62](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py#L38-L62)) |
| `s3a://lakehouse/bronze` | the first load only, before `infra/init_lakefs.py` imports the table into lakeFS |
| missing, or `s3a://bronze/main` | an error, because lakeFS `main` takes merges only ([`ingest_bronze.py` L130-L132](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L130-L132)) |

## DP2: bronze to silver

[`pipelines/spark/build_silver.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py)
fixes the known problems once and builds two silver tables:

| Silver table | From | Fixes |
|---|---|---|
| `silver.stg_transactions`, partitioned by `txn_date` | `bronze.raw_transactions` | dedup, `txn_unit` (34 units) + `txn_city_raw`, `auth_method` NULL -> `unknown_pre_regulation` |
| `silver.stg_customers` | `bronze.raw_customers` | `customer_unit` (34 units) + `city_raw` |

The job stops if a city name is missing from `ref_province_mapping`
([`build_silver.py` L28-L35](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L28-L35)).

### Incremental load of silver

The job reads only new bronze export dates, deduplicates them and `MERGE`s on `transaction_id`. Only a later
`created_ts` replaces a row, so re-runs cannot double count
([`build_silver.py` L83-L91](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L83-L91)).
After the last 6 export dates were deleted, a re-run merged exactly 47,226 rows back in 64 s.

### Before / after (full build, 146 s)

| Measure | Bronze (before) | Silver (after) |
|---|---:|---:|
| Rows | 8,159,516 | 7,999,526 |
| Distinct `transaction_id` | 7,999,526 | 7,999,526 |
| Settled spend (VND, Vietnamese dong) | 3,625,268,094,000 | 3,554,102,498,000 |
| NULL `auth_method` | 1,455,416 | 0 (1,426,881 rows `unknown_pre_regulation`) |

Without dedup, settled spend is 2.00% too high, and 878,795 rows (10.99%) carry an old or stale location name. This
table follows HCMC around the 2025-07-01 relabel, in billion VND and share of rows:

| Month | By raw name | By `txn_unit` | Binh Duong (raw) | Share raw | Share unit |
|---|---:|---:|---:|---:|---:|
| 2025-05 | 51.9 | 64.9 | 8.5 | 47.8% | 59.9% |
| 2025-06 | 49.7 | 62.0 | 8.0 | 48.0% | 60.0% |
| 2025-07 | 63.5 | 64.1 | 0.4 | 59.5% | 60.1% |
| 2025-08 | 64.1 | 64.7 | 0.4 | 59.3% | 59.9% |

The chart at the top plots this series: by raw name, HCMC jumps 28% in July 2025; by `txn_unit`, it is flat. Run
`python docs/diagrams/hcmc_spend.py` to redraw the chart.

## DP2: gold with dbt-spark

The dbt project in
[`pipelines/dbt/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/dbt)
([dbt_gold.md](dbt_gold.md)) writes gold as Delta tables registered in the Hive Metastore. Runs by hand use the
Spark Thrift Server (profile `dbt`, port 10000, target `local`); Airflow uses dbt's own Spark session (target
`session`).

### SCD2 `gold.dim_customer`

Gold keeps customer history as SCD2: every version, with valid-from and valid-to dates. A dbt snapshot would lose the
source's customer versions, so `dim_customer` is a model over `silver.stg_customers`. `lag()` compares a hash of the
tracked attributes with the previous row and keeps only changes; `lead()` gives `valid_to_ts` (exclusive; an open
version ends at 9999-12-31) and `is_current`
([`pipelines/dbt/models/gold/dim_customer.sql`
L4-L38](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/dim_customer.sql#L4-L38)).
Comparing the city as `customer_unit` keeps the 2025-07-01 relabel from creating versions:

| Count | Rows |
|---|---:|
| Source rows (`stg_customers`) | 193,207 |
| SCD2 versions comparing the raw city name | 160,802 |
| SCD2 versions comparing `customer_unit` (= `dim_customer`) | 144,167 |
| Spurious versions avoided | 16,635 |
| Current versions (one per customer) | 100,000 |

`dbt build` passes 8 of 8: the model and 7 tests, including one current version per customer and no gaps or overlaps.

### Point-in-time join

The fact table resolves `customer_sk` at build time with a point-in-time join, so queries can join `dim_customer`
without a date range
([`pipelines/dbt/models/gold/fact_transaction.sql`
L36-L39](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/fact_transaction.sql#L36-L39)):

```sql
from txn t
join {{ ref('dim_card') }} c on c.card_id = t.card_id
left join {{ ref('dim_customer') }} d
    on d.customer_id = c.customer_id and t.txn_ts >= d.valid_from_ts and t.txn_ts < d.valid_to_ts
```

For the 977,652 online payments of the 15,393 customers who moved, the payment's unit should match the holder's
home unit at that time:

| Join | Home unit matches `txn_unit` |
|---|---:|
| Point in time: `valid_from_ts <= txn_ts < valid_to_ts` | 100.0% |
| Current version only (`is_current`) | 76.7% |

The current version puts every payment before a move in the wrong unit.

### Star schema

| Model | Grain | Rows | Built from |
|---|---|---:|---|
| `fact_transaction` (incremental, by `txn_month`) | one settled transaction | 7,879,773 (315,913 in USD) | `stg_transactions` |
| `dim_customer` (SCD2) | one customer version | 144,167 | `stg_customers` |
| `dim_card` | one card with its owner | 130,120 | `raw_cards` + `raw_accounts` |
| `dim_merchant` | one merchant (200 foreign) | 5,200 | `raw_merchants` |
| `dim_date` | one day, 2024-01-01 to 2026-10-15 | 1,019 | generated |

Reversed transactions (119,753) are left out, because no money moved. Fraud labels change later, so they live in
`gold.label_transaction` ([labels](#dp2-labels-with-label-delay)).

All 27 `dbt build` tests pass, including key checks (`relationships`) and a check that the fact matches silver
(7,879,773 rows, 3,554,102,498,000 VND). The fact loads incrementally: re-adding the last 5 export dates with
`dbt run --select fact_transaction` merged 38,752 rows in 25 s, against 60 s for a full refresh.

## DP2: labels with label delay

[`pipelines/spark/build_labels.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_labels.py)
writes `gold.label_transaction`, one row per transaction, partitioned by `event_month`.

A fraud dispute arrives 1 to 60 days after the payment, so labels change after they are written. Each run takes
`--as-of D`, sees only data up to D, and `MERGE`s. New transactions are inserted with the disputes known so far.
Older transactions with a new dispute flip to `is_fraud = true`, and the `MERGE` scans only the last 3 months of
partitions. Each run's commit carries `label_as_of=D`, so `VERSION AS OF` returns the labels as known on D
([`build_labels.py` L67-L83](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_labels.py#L67-L83)):

```python
    spark.conf.set("spark.databricks.delta.commitInfo.userMetadata", f"label_as_of={as_of}")
    if not exists:
        src.repartition("event_month").write.format("delta").partitionBy("event_month").save(PATH)
        spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} USING DELTA LOCATION '{PATH}'")
    else:
        # Older rows only need the label columns; disputes are at most 60 days late, so only the last 3 months change.
        flips = (fraud.where(F.col("fraud_reported_ts") >= F.lit(start))
                 .join(new_txn.select("transaction_id"), "transaction_id", "left_anti")
                 .withColumn("is_fraud", F.lit(True)).withColumn("label_as_of", F.lit(as_of)))
        oldest = (start - dt.timedelta(days=MATURITY_DAYS + 31)).strftime("%Y-%m")
        (DeltaTable.forName(spark, TABLE).alias("t")
         .merge(src.unionByName(flips, allowMissingColumns=True).alias("s"),
                f"t.event_month >= '{oldest}' AND t.transaction_id = s.transaction_id")
         .whenMatchedUpdate(condition="t.is_fraud <> s.is_fraud",
                            set={c: f"s.{c}" for c in ("is_fraud", "fraud_reported_ts", "label_as_of")})
         .whenNotMatchedInsertAll(condition="s.event_timestamp IS NOT NULL")
         .execute())
```

A replay ran once per month end, about 60 s per run:

| Version | `label_as_of` | New rows | Labels flipped | Files removed / added |
|---:|---|---:|---:|---|
| 0 | 2026-06-30 | 7,159,417 | | 0 / 30 |
| 1 | 2026-07-31 | 243,823 | 409 | 2 / 3 |
| 2 | 2026-08-31 | 242,706 | 381 | 2 / 3 |
| 3 | 2026-09-30 | 235,497 | 356 | 2 / 3 |
| 4 | 2026-10-15 | 118,083 | 287 | 2 / 3 |

The final table has 7,999,526 rows and 23,594 frauds. The June 2026 fraud rate climbs as disputes arrive, while the
rate over mature rows (`event_timestamp < label_as_of - 60 days`) stays fixed:

| Version (`label_as_of`) | June 2026 fraud rate | Mature rows | Mature fraud rate |
|---|---:|---:|---:|
| 0 (2026-06-30) | 0.141% | 6,680,600 | 0.2999% |
| 1 (2026-07-31) | 0.302% | 6,924,346 | 0.2995% |
| 2 (2026-08-31) | 0.311% | 7,167,311 | 0.3000% |
| 3 (2026-09-30) | 0.311% | 7,403,240 | 0.3000% |
| 4 (2026-10-15) | 0.311% | 7,520,544 | 0.2999% |

Layer 2 reads `VERSION AS OF` its model's training version and keeps only mature rows, so the training set does
not depend on when it was built.

## DP3: features

[`pipelines/spark/build_features.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_features.py)
writes `gold.feat_card_txn_stats_daily`, the offline source of the Feast feature view `card_txn_stats_daily`. It has
one row per card and active day L, with per-card statistics over 30, 90 and 180 days. After the run of 2026-11-12 it
holds 7,830,568 rows for 129,830 cards; the means below cover days up to 2026-11-03.

| Feature | Window (days up to L) | Mean |
|---|---|---:|
| `txn_count_30d` | 30 | 2.97 |
| `distinct_merchants_30d` | 30 | 2.67 |
| `avg_amount_90d`, `std_amount_90d` (VND) | 90 | 452,293 / 453,999 |
| `ecom_ratio_90d` | 90 | 0.719 |
| `foreign_txn_ratio_90d` (`currency != VND`) | 90 | 0.040 |
| `dispute_count_180d` (by `reported_ts`) | 180 | 0.047 |

Each window ends at L, and `event_timestamp` is L + 1 day 00:00, when the nightly run writes the row. For a payment
on day D, Feast's point-in-time join therefore sees the card's last active day before D, so training never sees the
future. That row is the same one the online store holds at scoring time.

Same-day payments are left to the Flink stream features (1 hour windows). `stats_ts` repeats `event_timestamp`,
because Feast does not serve the event timestamp. A leakage check at the end recomputes 500 random rows with plain
date filters, and all match
([`build_features.py` L76-L93](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_features.py#L76-L93)).

## Run it

Run these from the repo root; the `batch` profile also needs the `core` profile. Airflow runs the released copy
instead of the working tree ([airflow.md, Releases](airflow.md#releases-cicd)):

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile batch up -d --build

# DP1, first load (before infra/init_lakefs.py moves bronze.raw_transactions into lakeFS)
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --txn-root s3a://lakehouse/bronze
# DP1 after that, as the Airflow tasks run it: the exports go on a lakeFS run branch (DP1 creates, validates and merges it)
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part core_banking
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part exports --txn-root s3a://bronze/dp1_20261015
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --part landing

# DP2: bronze to silver
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_silver.py

# Gold with dbt-spark
docker compose -f infra/docker-compose.yaml --profile dbt up -d spark-thrift
.venv/Scripts/dbt build --project-dir pipelines/dbt --profiles-dir pipelines/dbt     # models + tests

# Labels with label delay
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_labels.py --as-of 2026-06-30
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_labels.py            # up to the last txn date
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_labels.py --report   # time travel

# DP3: features
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_features.py
```

The `--part exports` command needs the lakeFS branch `dp1_20261015`, which DP1's `create_branch` task makes.

## Gotchas

- Spark gets `Invalid method name: 'get_table'`, because its built-in Hive 2.3 client cannot call a 4.x metastore.
  Run Hive Metastore 3.1.3.
- An exact `count(DISTINCT transaction_id)` over 8M rows exceeds Trino's default per-node memory (about 500 MB). Use
  `approx_distinct`.
- dbt's `dim_date` and incremental filter fail on the Thrift Server with a `ClassCastException`; see
  [dbt_gold.md, Gotchas](dbt_gold.md#gotchas).

## Limits

- DP3 rewrites the whole feature table (7,830,568 rows) every run. An incremental run would recompute only new days
  ([`build_features.py` L71-L72](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_features.py#L71-L72)).
