# Storage optimization

**Status:** done; the benchmarks run by hand in `spark-master` (profile `batch`) and in the Postgres database
`serving` (profile `core`); last measured on the 2026-10-17 layout run and the 2026-10-25 index re-run.

How data is laid out on disk sets how fast queries read it in both Layer 1 (data platform,
[architecture.md](../architecture.md#layer-1-the-data-platform-top-band)) stores. The lakehouse holds the gold tables
that DP2 writes ([spark_jobs.md](../data-platform/spark_jobs.md)) and Trino, DP3 and training read
([schema_design.md](../data-platform/schema_design.md)). Its Delta tables on SeaweedFS, scanned by Spark and Trino,
are tuned by file layout: how rows are split into files and sorted inside them. `OPTIMIZE ZORDER BY (card_id)` cuts a
card lookup from 14.8 s to 0.71 s. The serving database (Postgres), which answers small queries from dashboards and
analysts, is tuned by indexes: a B-tree index cuts one card's payments from 78.5 ms to 0.053 ms.

Code: [`pipelines/spark/storage_layout.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/storage_layout.py) ·
[`pipelines/spark/load_serving.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/load_serving.py) ·
[`infra/sql/serving_indexes.sql`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/sql/serving_indexes.sql)

| Store | Slow before | Fix | After |
|---|---|---|---|
| [Lakehouse](#lakehouse-layout) | card lookup, month partitions: 14.8 s, 6,800 small files | `OPTIMIZE ZORDER BY (card_id)` | 0.71 s, 34 files |
| [Postgres](#serving-database-postgres) | one card's payments: Parallel Seq Scan, 78.5 ms | B-tree `(card_id, txn_ts DESC)` | Index Scan, 0.053 ms |
| Postgres | 7-day spend per unit: Parallel Seq Scan, 68.6 ms | BRIN (block range) index `(txn_ts)` | Bitmap Heap Scan, 17.0 ms |

The lakehouse numbers come from the job's `layout.log` of the run of 2026-10-17:

![Git Bash: layout.log of 2026-10-17 19:31, write by city 66 s 12,800 files, by month 40 s 6,800 files, OPTIMIZE 165 files, ZORDER 100 files, then 12 query lines down to ZORDER card lookup 0.71 s 34 files 127.9 MB](../images/storage_layout_log.png)

## Lakehouse layout

[`pipelines/spark/storage_layout.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/storage_layout.py)
writes `gold.fact_transaction` (7.9M rows) to `s3a://lakehouse/lab/` twice after a 200-way shuffle, partitioned by
raw city and by month. These benchmark tables are not in the metastore and touch nothing the pipelines read. The job
then runs `OPTIMIZE`, then `OPTIMIZE ZORDER BY (card_id)`, on the month layout and times three queries on every
layout. Each query time is the median of 3 runs after a warm-up
([`pipelines/spark/storage_layout.py` L34-L46](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/storage_layout.py#L34-L46)).

### Writes: small files before, packed files after

| Layout | Files | Avg file | Write |
|---|---:|---:|---:|
| `partitionBy(txn_city_raw)` | 12,800 | 0.05 MB | 66 s |
| `partitionBy(txn_month)`, naive (version 0) | 6,800 | 0.08 MB | 40 s |
| + `OPTIMIZE` (version 1) | 165 | 2.88 MB | 34 s |
| + `OPTIMIZE ZORDER BY (card_id)` (version 2) | 100 | 3.74 MB | 34 s |

Each shuffle task writes one file per partition value. That gives 200 × 64 raw city names = 12,800 files and
200 × 34 months = 6,800 files
([`pipelines/spark/storage_layout.py` L79-L90](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/storage_layout.py#L79-L90)):

```python
    by_city, by_month = f"{LAB}/fact_by_city", f"{LAB}/fact_by_month"
    for path, col in ((by_city, "txn_city_raw"), (by_month, "txn_month")):
        t0 = time.perf_counter()
        fact.repartition(SHUFFLE).write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
            .partitionBy(col).save(path)
        print(f"write partitionBy({col}): {time.perf_counter() - t0:.0f} s, {detail(spark, path)}")
    for extra in ("", " ZORDER BY (card_id)"):
        t0 = time.perf_counter()
        spark.sql(f"OPTIMIZE delta.`{by_month}`{extra}").collect()
        print(f"OPTIMIZE{extra}: {time.perf_counter() - t0:.0f} s, {detail(spark, by_month)}")
    last = spark.sql(f"DESCRIBE HISTORY delta.`{by_month}`").agg(F.max("version")).first()[0]
    versions = {"naive": last - 2, "OPTIMIZE": last - 1, "OPTIMIZE ZORDER": last}
```

### Queries on each layout

The queries are the busiest card's payments, spend per unit in 2026-06, and spend in the raw city "Da Nang"
([`pipelines/spark/storage_layout.py` L72-L77](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/storage_layout.py#L72-L77)).
The Z-order layout is the fastest for the card lookup (0.71 s) and the month by unit (0.36 s). The city layout is the
fastest only for its own query (0.64 s).

| Layout | Card lookup | Month by unit | One city |
|---|---|---|---|
| by city | 21.9 s, 12,620 files, 575 MB | 18.3 s, 9,182 files, 551 MB | 0.64 s, 200 files, 22 MB |
| by month, naive | 14.8 s, 6,800 files, 555 MB | 0.64 s, 200 files, 16 MB | 14.9 s, 6,800 files, 555 MB |
| by month, `OPTIMIZE` | 1.95 s, 165 files, 475 MB | 0.40 s, 5 files, 14 MB | 1.94 s, 165 files, 475 MB |
| by month, `OPTIMIZE ZORDER BY (card_id)` | 0.71 s, 34 files, 128 MB | 0.36 s, 3 files, 12 MB | 1.22 s, 100 files, 374 MB |

- Opening files costs more than reading bytes. The naive month layout reads about as much as after `OPTIMIZE` but
  takes 7.6× longer, because it opens 6,800 S3 objects. `OPTIMIZE` (bin-packing) leaves 165 files.
- Partition on an evenly sized column that queries filter on. City wins only its own query, and Ho Chi Minh City
  has 48% to 60% of the rows by raw name. Reports and nightly loads filter on month.
- Z-order suits a high-cardinality column like `card_id` (130k values). After `ZORDER BY (card_id)`, each file holds
  a narrow `card_id` range, so the min/max statistics in the Delta log skip 66 of the 100 files.

So the gold tables are partitioned by month
([`pipelines/dbt/models/gold/fact_transaction.sql` L4-L9](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/dbt/models/gold/fact_transaction.sql#L4-L9),
[`pipelines/spark/build_labels.py` L69](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_labels.py#L69)).

### Card lookup in the History Server

In the Spark History Server, the naive card lookup (query 543, 15 s) reads 554.8 MiB and all 7,879,773 rows of the
34 months to keep 107:

![History Server, query 543: Scan parquet 6,800 files, 554.8 MiB, 7,879,773 rows, 34 partitions; Filter keeps 107 rows; 15 s](../images/storage_card_lookup_naive.png)

After `ZORDER BY (card_id)`, the same lookup (query 594, 0.7 s) reads 127.9 MiB and 2,600,657 rows:

![History Server, query 594: Scan parquet 34 files, 127.9 MiB, 2,600,657 rows, 34 partitions; Filter keeps 107 rows; 0.7 s](../images/storage_card_lookup_zorder.png)

## Serving database (Postgres)

[`pipelines/spark/load_serving.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/load_serving.py)
copies the last 180 days of `fact_transaction` into one flat table, `mart.obt_card_txn` (1,392,065 rows, 209 MB), in
`txn_ts` order
([`pipelines/spark/load_serving.py` L24-L28](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/load_serving.py#L24-L28)).
[`infra/sql/serving_indexes.sql`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/sql/serving_indexes.sql)
runs both query patterns with `EXPLAIN` before and after it adds a B-tree and a BRIN index:

| Query pattern | Index | Before | After |
|---|---|---|---|
| One card's payments in the last 90 days, newest first, `LIMIT 50` | B-tree `(card_id, txn_ts DESC)`, 54 MB | Parallel Seq Scan, 26,874 buffers, 78.5 ms | Index Scan, 22 buffers, 0.053 ms |
| Spend per unit over the last 7 days | BRIN `(txn_ts)`, 24 kB | Parallel Seq Scan, 26,778 buffers, 68.6 ms | Bitmap Heap Scan on 1,162 blocks, 17.0 ms |

Numbers are the warm-cache second run of each `EXPLAIN (ANALYZE, BUFFERS)`. The script also builds a plain B-tree on
`txn_ts`, only to compare sizes
([`infra/sql/serving_indexes.sql` L28-L34](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/sql/serving_indexes.sql#L28-L34)):

```sql
CREATE INDEX ix_obt_card_ts ON mart.obt_card_txn (card_id, txn_ts DESC);
CREATE INDEX brin_obt_ts ON mart.obt_card_txn USING brin (txn_ts);
CREATE INDEX btree_obt_ts ON mart.obt_card_txn (txn_ts);   -- only to compare sizes, dropped below
\echo '== index sizes'
SELECT relname AS index, pg_size_pretty(pg_relation_size(oid)) AS size FROM pg_class
WHERE relname IN ('ix_obt_card_ts', 'brin_obt_ts', 'btree_obt_ts') ORDER BY pg_relation_size(oid) DESC;
DROP INDEX mart.btree_obt_ts;
```

- The composite B-tree matches both the filter and the sort, so Postgres reads 18 rows and stops.
- BRIN stores only the min/max `txn_ts` per block range, so it is 24 kB against 29 MB for a B-tree. It works
  because the table is loaded in time order; in random insert order, BRIN would match every range.

### Re-run of 2026-10-25

The re-run gave the same plans, with timings a few ms apart. Before the indexes (71.7 ms and 72.3 ms):

![Git Bash: serving_indexes.sql before the indexes, 1,392,065 rows 209 MB; card lookup Parallel Seq Scan, 1722 hit + 25152 read buffers, 71.683 ms; 7-day spend Parallel Seq Scan, 1818 + 24960 buffers, 72.347 ms](../images/serving_explain_before.png)

After the indexes (0.051 ms and 18.0 ms):

![Git Bash: index sizes ix_obt_card_ts 54 MB, btree_obt_ts 29 MB, brin_obt_ts 24 kB; card lookup Index Scan 22 buffers 0.051 ms; 7-day spend Bitmap Heap Scan via brin_obt_ts, lossy 1162, 6069 removed by recheck, 18.002 ms](../images/serving_explain_after.png)

## Run it

Run these from the repo root. Stop `spark-thrift` first, because it holds worker cores (as in
[spark_optimization.md](spark_optimization.md)):

```bash
docker compose -f infra/docker-compose.yaml stop spark-thrift
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/storage_layout.py
```

For the serving database, create it, load the table, then run the indexes script:

```bash
docker compose -f infra/docker-compose.yaml exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d core_banking -c "CREATE DATABASE serving"'
docker compose -f infra/docker-compose.yaml exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d serving -c "CREATE SCHEMA mart"'
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/load_serving.py
docker compose -f infra/docker-compose.yaml exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d serving' < infra/sql/serving_indexes.sql
```

## Gotchas

- `OPTIMIZE` aims at 1 GB files, one per month here, which leaves Z-order nothing to skip. The job sets
  `spark.databricks.delta.optimize.maxFileSize` to 4 MB so a month has several files, as at 100 GB
  ([`pipelines/spark/storage_layout.py` L68-L70](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/storage_layout.py#L68-L70)).

## Limits

- The serving table shares the Postgres instance with `core_banking` to save RAM. A real setup gives it its own
  server.
