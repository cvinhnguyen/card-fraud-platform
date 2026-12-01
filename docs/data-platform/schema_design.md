# Schema design

**Status:** done; DP1 to DP3 write the pipeline tables on the compose profiles `batch` and `dbt`; the measured row
counts are in [spark_jobs.md](spark_jobs.md).

Layer 1 (data platform) keeps its lakehouse tables in three zones: bronze copies the sources, silver cleans them, and
gold holds the star schema, labels and features for Layer 2. Every table is a Delta table, and each has a grain (what
one row means), key and load mode. The pipeline tables are registered in the Hive Metastore, so Spark, dbt and Trino
share one name per table. Customer history is SCD2 (slowly changing dimension type 2: versions with validity
ranges); comparing the 34-unit province value avoids 16,635 spurious versions from the 2025-07-01 province relabel.

Code: [`pipelines/spark/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/spark) ·
[`pipelines/dbt/models/gold/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/dbt/models/gold) ·
[`docs/diagrams/er.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/diagrams/er.py)

![Gold ER diagram: fact_transaction with dim_customer (SCD2), dim_date, dim_card, dim_merchant; label_transaction and feat_card_txn_stats_daily](../images/er-gold.png)

## Zones

Three pipelines write the zones: DP1 (ingest to bronze), DP2 (bronze to silver and gold) and DP3 (gold to features).
[airflow.md](airflow.md) explains what starts each one. DP1 fills bronze from the core banking Postgres, the nightly
export and the Flink landing files, and each later job reads the zone before its own. The compose profile `batch`
runs Spark, the Hive Metastore, lakeFS and Trino; the profile `dbt` adds the Spark Thrift Server.

| Zone | Location | Written by | What it holds |
|---|---|---|---|
| bronze | `s3a://lakehouse/bronze/`; `raw_transactions` in the lakeFS repository `bronze` ([novel_lakefs_wap.md](novel_lakefs_wap.md)) | [`pipelines/spark/ingest_bronze.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py) (DP1) | Source copies, duplicates included |
| silver | `s3a://lakehouse/silver/` | [`pipelines/spark/build_silver.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py) (DP2) | Deduplicated rows mapped to the 34 units |
| gold | `s3a://lakehouse/gold/` | dbt models, [`pipelines/spark/build_labels.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_labels.py), [`pipelines/spark/build_features.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_features.py) (DP3), `push-offline` | Star schema, labels and features for Layer 2 |

Trino reads the tables as `delta.<zone>.<table>`. `bronze.raw_transactions` is in lakeFS instead
(`lakefs.bronze.raw_transactions`), so a bad export can be held back
([`pipelines/spark/ingest_bronze.py`
L44-L55](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L44-L55)).
Analysts query every zone through Trino, and DataHub shows the lineage ([datahub.md](datahub.md)). Feast copies the
features into the online store for scoring ([feature_store.md](../ml-platform/feature_store.md)), and training reads
the labels and, through Feast, the features ([ml_training.md](../ml-platform/ml_training.md)).

Bronze and silver are PySpark jobs, because the dedup and `MERGE` need DataFrame-level control. Gold is SQL in
dbt, tested with `dbt build`
([`pipelines/dbt/dbt_project.yml`
L12-L17](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/dbt_project.yml#L12-L17)). The skew benchmark
[`pipelines/spark/skew_join.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/skew_join.py)
is a separate job.

## Tables and grain

A table's prefix gives its zone and kind ([Naming](#naming)).

| Table | Grain (one row is) | Key | Partitioned by | Load |
|---|---|---|---|---|
| `bronze.raw_transactions` | one exported row (duplicates included) | none | `export_date` | append new export dates through a lakeFS branch |
| `bronze.raw_<table>` (6 tables) | one source row | source PK | | full snapshot overwrite |
| `silver.stg_transactions` | one transaction (latest `created_ts`) | `transaction_id` | `txn_date` | `MERGE` new export dates |
| `silver.stg_customers` | one customer version | `customer_id`, `updated_ts` | | overwrite |
| `gold.dim_customer` | one customer version (SCD2) | `customer_sk` | | dbt table |
| `gold.dim_card` | one card | `card_id` | | dbt table |
| `gold.dim_merchant` | one merchant | `merchant_id` | | dbt table |
| `gold.dim_date` | one calendar day | `date_key` (`yyyyMMdd`) | | dbt table |
| `gold.fact_transaction` | one settled transaction | `transaction_id` | `txn_month` | dbt incremental `MERGE` |
| `gold.label_transaction` | one transaction as labelled on `label_as_of` | `transaction_id` | `event_month` | `MERGE` per `--as-of` run |
| `gold.feat_card_txn_stats_daily` | one card on one active day | `card_id`, `event_timestamp` | | overwrite |
| `gold.feat_card_auth_rt` | one authorization with its card's realtime features | `card_id`, `event_timestamp` | | append by `push-offline`, not in the metastore |
| `gold.feat_card_device` | one (card, device) pair | `card_id`, `device_id` | | append by `push-offline`, not in the metastore |

## Zone flow

The Spark jobs in `pipelines/spark/*.py` and the dbt models read these tables:

| Table | Read by | Writes |
|---|---|---|
| `bronze.raw_transactions` | `build_silver.py` (DP2) | `silver.stg_transactions` |
| `bronze.raw_customers` | `build_silver.py` (DP2) | `silver.stg_customers` |
| `bronze.raw_ref_province_mapping` | `build_silver.py` (DP2), as a lookup | the 34-unit columns in silver |
| `bronze.raw_cards`, `bronze.raw_accounts` | dbt, `build_labels.py` | `gold.dim_card`, `gold.label_transaction` |
| `bronze.raw_merchants` | dbt | `gold.dim_merchant` |
| `bronze.raw_disputes` | `build_labels.py`, `build_features.py` (DP3) | `gold.label_transaction`, `gold.feat_card_txn_stats_daily` |
| `bronze.raw_card_authorizations` | Layer 2's `TrainingDataService` ([`ml/fraud_ml/data.py` L98-L100](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/data.py#L98-L100)) and `ml/jobs/drift_job.py` | each payment's `device_id` |
| `silver.stg_transactions` | dbt, `build_labels.py` | `gold.dim_date`, `gold.fact_transaction`, `gold.label_transaction` |
| `silver.stg_customers` | dbt | `gold.dim_customer` (SCD2) |
| `gold.fact_transaction` | `build_features.py` (DP3) | `gold.feat_card_txn_stats_daily` |

## Naming

| Prefix | Zone | Meaning | Example |
|---|---|---|---|
| `raw_` | bronze | copy of a source | `raw_transactions` |
| `stg_` | silver | cleaned, same grain as the source | `stg_transactions` |
| `dim_` | gold | dimension (who, what, where, when) | `dim_customer` |
| `fact_` | gold | events at a fixed grain | `fact_transaction` |
| `label_` | gold | ML labels, updated later | `label_transaction` |
| `feat_` | gold | ML features (Feast offline source) | `feat_card_txn_stats_daily` |

| Column kind | Rule | Examples |
|---|---|---|
| any | `snake_case` | |
| timestamp | ends in `_ts`, Vietnam local time | `txn_ts`, `valid_from_ts` |
| key | surrogate keys end in `_sk`, natural keys in `_id` | |
| boolean | starts with `is_` | |
| amount | carries the unit | `amount_vnd` |
| pipeline metadata | starts with `_` | `_ingested_at`, `_source`, `_processed_at` |

## ER diagrams

[`docs/diagrams/er.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/diagrams/er.py)
draws the ER (entity-relationship) diagrams; a dashed line is a name lookup. Bronze lines are source keys that
nothing enforces, so `raw_transactions` keeps the 2% duplicate `transaction_id`s.

![Bronze ER diagram: raw_transactions and raw_card_authorizations in the middle, the core banking tables around them](../images/er-bronze.png)

DP2 cleans `stg_transactions` and `stg_customers`; badges mark the columns it changes. Gold reads the other bronze
tables as they are.

![Silver ER diagram: stg_transactions and stg_customers with their new, renamed and changed columns, linked through raw_cards and raw_accounts](../images/er-silver.png)

[spark_jobs.md](spark_jobs.md#before--after-full-build-146-s) and
[spark_optimization.md](../performance/spark_optimization.md#duplicates) give the before and after numbers.

The gold diagram at the top is the dbt star schema around `fact_transaction`, plus the label and feature tables.

## Lineage

dbt's docs site shows the lineage of `fact_transaction` ([dbt_gold.md](dbt_gold.md)):

![dbt docs: fact_transaction built from silver.stg_transactions, dim_card and dim_customer (SCD2); sources in green](../images/dbt_docs_lineage.png)

DataHub shows the lineage of the feature table:

![DataHub: feat_card_txn_stats_daily built from gold.fact_transaction and bronze.raw_disputes](../images/datahub_lineage_feat.png)

## Design choices

| Choice | Reason |
|---|---|
| SCD2 `dim_customer` with `valid_to_ts` exclusive; the open version ends at 9999-12-31 | A point-in-time join is `valid_from_ts <= ts < valid_to_ts`. Comparing `customer_unit` avoids 16,635 versions from the 2025-07-01 province relabel. |
| `fact_transaction.customer_sk` resolved at build time | Queries join on `customer_sk` without a date condition. |
| Each location keeps the 34-unit value (`txn_unit`, `customer_unit`, `merchant_unit`) and the raw string (`txn_city_raw`, `city_raw`) | The raw string serves audits ([`pipelines/spark/build_silver.py` L28-L31](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L28-L31)). |
| Labels in their own table; each `MERGE` run is a Delta version tagged `label_as_of=<date>` | A label can flip up to 60 days after the payment ([`pipelines/spark/build_labels.py` L67-L69](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_labels.py#L67-L69)). |
| A feature row for active day L has `event_timestamp` = L + 1 day; `created` is the processing time | A point-in-time join never sees the payment being scored ([`pipelines/spark/build_features.py` L67-L69](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_features.py#L67-L69)). |
| Fact and labels partitioned by month (`txn_month`, `event_month`), silver by day (`txn_date`) | A `MERGE` of recent data rewrites only the last partitions ([`pipelines/spark/build_silver.py` L83-L84](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_silver.py#L83-L84)). |

A new SCD2 version starts only when the hash of the tracked attributes changes
([`pipelines/dbt/models/gold/dim_customer.sql`
L4-L22](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/dim_customer.sql#L4-L22)):

```sql
with src as (
    select
        *,
        md5(to_json(named_struct(
            'full_name', full_name, 'dob', dob, 'unit', customer_unit,
            'income_band', income_band, 'risk_tier', risk_tier, 'kyc_level', kyc_level
        ))) as attr_hash
    from {{ source('silver', 'stg_customers') }}
),

flagged as (
    select *, lag(attr_hash) over (partition by customer_id order by updated_ts) as prev_hash
    from src
),

versions as (
    select * from flagged
    where prev_hash is null or prev_hash != attr_hash
)
```

Each version's validity range comes from the next version's `updated_ts`
([`pipelines/dbt/models/gold/dim_customer.sql`
L34-L38](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/dim_customer.sql#L34-L38)):

```sql
    updated_ts as valid_from_ts,
    coalesce(lead(updated_ts) over (partition by customer_id order by updated_ts),
             timestamp_ntz '9999-12-31 00:00:00') as valid_to_ts,   -- exclusive end; open-ended = 9999-12-31
    lead(updated_ts) over (partition by customer_id order by updated_ts) is null as is_current
from versions
```

The fact table's config sets the merge key and month partitions
([`pipelines/dbt/models/gold/fact_transaction.sql`
L4-L9](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/fact_transaction.sql#L4-L9)):

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='transaction_id',
    partition_by=['txn_month'],
) }}
```

This point-in-time join sets `customer_sk`
([`pipelines/dbt/models/gold/fact_transaction.sql`
L36-L39](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/fact_transaction.sql#L36-L39)):

```sql
from txn t
join {{ ref('dim_card') }} c on c.card_id = t.card_id
left join {{ ref('dim_customer') }} d
    on d.customer_id = c.customer_id and t.txn_ts >= d.valid_from_ts and t.txn_ts < d.valid_to_ts
```

## Run it

[spark_jobs.md](spark_jobs.md#run-it) has the commands that build the tables. To redraw the ER diagrams, run this
from the repo root; Chrome or Edge renders the PNGs:

```bash
python docs/diagrams/er.py              # all three zones -> docs/images/er-<zone>.svg + .png
python docs/diagrams/er.py gold         # only the named zones (bronze, silver, gold)
```
