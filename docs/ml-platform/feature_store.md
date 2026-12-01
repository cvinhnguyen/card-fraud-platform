# Feature store (Feast)

**Status:** done; Feast runs as a library in the Scoring API, Airflow, Jupyter and training pods, the push jobs as
containers in profile `ml`; last measured on the 2026-11-12 materialize run.

The feature store defines the model's 20 features once, in one Feast 0.66 repository that is the hand-over between
Layer 1 (data platform), which writes them, and Layer 2 (ML platform), which reads them
([overview](../architecture.md#the-hand-over-feast)). Because training and serving read the same definitions,
production never computes a feature differently from training. The offline store (Delta tables, read with Spark)
builds training sets, and the online store (Redis) answers the Scoring API in milliseconds. On 2026-11-12 the daily
load (business day 2026-11-08) left 0 of 200 sampled cards missing or stale in Redis.

Code: [`ml/feature_repo/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/ml/feature_repo) · [`ml/jobs/push_job.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/push_job.py) · [`pipelines/airflow/dags/feast_materialize.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/feast_materialize.py)

```mermaid
flowchart LR
    DP3["DP3 feature pipeline<br/>(Spark, on each new gold version)"] --> stats["gold.feat_card_txn_stats_daily"]
    dbt["dbt (DP2)"] --> dim["gold.dim_card"]
    auth["Kafka card_authorizations"] --> rt["Flink rt_features.py"] --> trt["Kafka card_features_rt"]
    auth --> dev["Flink device_seen.py"] --> tdev["Kafka card_device_seen"]
    trt & tdev --> A["push-online<br/>(container)"] --> redis[("Redis online store")]
    trt & tdev --> B["push-offline<br/>(container)"] --> deltart["gold.feat_card_auth_rt / feat_card_device"]
    stats --> mat["incremental materialize pipeline<br/>(DAG feast_materialize)"] --> redis
    stats & dim & deltart --> off["Spark offline store"] --> train["training (point-in-time join)"]
    redis --> api["Scoring API"]
```

## Feature views

DP3 computes the per-card statistics over 30, 90 and 180 days
([spark_jobs.md](../data-platform/spark_jobs.md#dp3-features)), Flink the realtime counts and sums over the last
10 minutes and hour ([flink_jobs.md](../data-platform/flink_jobs.md)), and dbt the card's static profile
([schema_design.md](../data-platform/schema_design.md)). Feast serves training rows ([ml_training.md](ml_training.md))
and a card's current features to the Scoring API ([serving.md](serving.md)) and Layer 3's MCP (Model Context
Protocol) server ([agents.md](../llm-platform/agents.md)).

`ml/feature_repo/` declares the entities, sources, feature views and the feature service `fraud_model_v1`, and
`feast apply` stores them in the registry. The views are in
[`ml/feature_repo/fraud_features.py`
L46-L72](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/feature_repo/fraud_features.py#L46-L72),
and the on-demand view is in [`fraud_features.py`
L80-L120](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/feature_repo/fraud_features.py#L80-L120):

| View | Source | Key | TTL (time to live) | Written by |
|---|---|---|---|---|
| `card_txn_stats_daily` | `gold.feat_card_txn_stats_daily` | card | none | DP3, one row after each day the card was active |
| `card_profile` | `gold.dim_card` (SQL query) | card | none | dbt |
| `card_auth_realtime` | push source `card_auth_rt_push`, batch source `gold.feat_card_auth_rt` | card | 1 h | Flink `rt_features.py`, `push-online` / `push-offline` |
| `card_device` | push source `card_device_push`, batch source `gold.feat_card_device` | card, device | none | Flink `device_seen.py`, `push-online` / `push-offline` |
| `fraud_request_features` | on demand: the request + the four views | | | computed per request (pandas) |

The feature service `fraud_model_v1` holds the 7 daily stats and the 13 on-demand features
([`fraud_features.py`
L123-L128](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/feature_repo/fraud_features.py#L123-L128)).
The model trains on this exact list and the API fetches it, so the two cannot drift apart.

## TTL

TTL is how old a stored value may be and still describe the card. It bounds the point-in-time join and
materialization, but online reads ignore it, so the on-demand view ages values from their own timestamps.

| View | TTL | Why |
|---|---|---|
| daily stats | none (`timedelta(0)`) | the newest row is the card's history however old; its age is the feature `days_since_last_active` |
| card profile | none | issue date, type, network never change |
| realtime | 1 h, the longest window | the on-demand view turns a value past its window into 0 both offline and online, so both paths agree |
| card device | none | "this card has used this device before" never expires |

The ageing in the on-demand view
([`fraud_features.py`
L103-L111](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/feature_repo/fraud_features.py#L103-L111)):

```python
# Realtime values were computed at the card's previous authorization. At request time a value is valid only
# inside its window. Past it, the card had no authorization in that window, so the value is 0. Inside it, the
# value is an upper bound: the oldest authorizations may have slid out of the window since.
age_s = (now - utc(df["rt_ts"])).dt.total_seconds()
for name, window_s in (("auth_count_10m", 600), ("amount_sum_1h", 3600), ("distinct_merchants_1h", 3600),
                       ("distinct_units_1h", 3600)):
    fresh = age_s.notna() & (age_s <= window_s)
    out[f"{name}_now"] = df[name].where(fresh, 0).fillna(0).astype("int64")
out["days_since_last_active"] = ((now - utc(df["stats_ts"])).dt.total_seconds() / 86400).astype("float64")
```

## Train / serve consistency

Training reads the offline store with a point-in-time join, so each payment gets the feature values from just before
it. Serving reads the online store, and the on-demand features (ages, ratios) run the same code as in training.
Three decisions keep the training rows identical to what the API sees:

1. Training joins at the payment time minus 1 ms
   ([`ml/fraud_ml/data.py`
   L109-L112](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/data.py#L109-L112)).
   When the API scores a payment, Flink has not processed it yet, so Redis holds only the *previous* authorizations.
2. A DP3 row for day L has `event_timestamp = L + 1` and windows that end at L
   ([`pipelines/spark/build_features.py`
   L67-L68](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/build_features.py#L67-L68)).
   A payment on day L+1 therefore sees the stats up to L, as Redis does that day.
3. The streaming features for history come from replaying the Kafka topic through the same Flink jobs and
   `push-offline` ([Kappa backfill](#kappa-backfill-history-of-the-streaming-features)). This Kappa approach keeps
   one code path for offline and online rows.

## Pipelines

Each night DP3 writes one row per active card and emits the Airflow dataset event `lakehouse://features`, which starts
the DAG `feast_materialize` to load the new rows into Redis. Flink writes the realtime features to Kafka
(`card_features_rt`, `card_device_seen`) within seconds. `push-online` writes them to Redis, and `push-offline` to
`gold.feat_card_auth_rt` and `gold.feat_card_device` in Delta.

| What | How | When |
|---|---|---|
| Daily stats to Redis | DAG `feast_materialize` ([`feast_materialize.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/feast_materialize.py), [run of 2026-11-12](#materialize-run-on-2026-11-12)) runs `feast materialize-incremental <day+1>`, then `ml/tools/check_online.py` compares a sample of cards in Redis with Delta | dataset event `lakehouse://features` from DP3 |
| Streaming to Redis | `push-online` (`ml/jobs/push_job.py --to online`) commits Kafka offsets after each write | continuous |
| Streaming to Delta | `push-offline` (`--to offline`) appends with `deltalake`, because Feast's Spark push writes Parquet that Delta readers ignore | continuous; `--until-idle` for the backfill |
| Definitions | `feast apply` from `ml/feature_repo/` | after a change |
| Bootstrap | `feast materialize 2000-01-01T00:00:00 <ds+1>T00:00:00`, because a first `materialize-incremental` looks back only a limited window and would skip old rows | once, before the first daily run |

The write-then-commit loop makes delivery at-least-once: a crash repeats the last batch instead of losing it
([`push_job.py`
L113-L122](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/push_job.py#L113-L122)):

```python
        if full or (now - last_flush >= max_wait_s and any(pending.values())):
            for topic, values in pending.items():
                if values:
                    source, schema = TOPICS[topic]
                    sink.write(source, to_frame(values, schema), schema)
                    written += len(values)
            consumer.commit(asynchronous=False)
            print(f"{group}: {written:,} rows written", flush=True)
            pending = {t: [] for t in TOPICS}
            last_flush = now
```

The Jenkins pipeline `stream-feature-jobs`
([`ml/jobs/Jenkinsfile.stream`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/Jenkinsfile.stream),
[cicd.md](../operations/cicd.md#stream-feature-jobs)) builds the push jobs' image, recreates both jobs and sends one
test row that must reach Redis and Delta. In build #2 it reached Redis in 12.4 s and Delta in 8.4 s:

![Jenkins stage view of stream-feature-jobs: build #2 ran tests, image, deploy and the online + offline smoke test](../images/cicd_stream-feature-jobs.png)

### Materialize run on 2026-11-12

DP3's dataset event started this run for business day 2026-11-08. `check_online` then found 0 of 200 sampled cards
missing or stale in Redis:

![Airflow feast_materialize, run of 2026-11-12 13:11, started by the dataset lakehouse://features/: materialize_incremental, then check_online, both success](../images/airflow_feast_materialize.png)

## Kappa backfill (history of the streaming features)

The backfill replays the Kafka topic from the start through the same Flink jobs and push jobs as live traffic
([Run it](#run-it) has the commands). The 8,119,499 authorizations gave 7,999,526 feature rows after the dedup
dropped 119,973 network retries (1.48%). Flink needed three runs to reach a steady rate:

| Run | Setting | Rate of `rt_features` |
|---|---|---|
| 1 | 4 slots, parallelism 1, Python state cache 1,000 keys (default) | 188 events/s (12 h) |
| 2 | 8 slots, parallelism 5, state cache 200k keys | 1,020 events/s for 2 minutes, then the 8 GB Docker VM swapped |
| 3 | 6 slots, parallelism 4, state cache 30k keys, push jobs after Flink | ~870 events/s, steady (~2.5 h) |

Each PyFlink element crosses to a one-core Python worker, so the job scales with parallelism until memory runs out,
at about 0.3 GB per slot.

## Run it

DP2 and DP3 must have run, and `push-offline` must have created its Delta tables ([Gotchas](#gotchas)):

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile ml up -d
docker compose -f infra/docker-compose.yaml exec notebook feast -c /opt/ml/feature_repo apply   # definitions, after a change
# bootstrap, once before the first daily run (see Pipelines)
docker compose -f infra/docker-compose.yaml exec notebook feast -c /opt/ml/feature_repo materialize 2000-01-01T00:00:00 <ds+1>T00:00:00
docker compose -f infra/docker-compose.yaml --profile ml up -d push-online push-offline         # the two push jobs
```

Replace `<ds+1>` with the day after the last feature date.

Kappa backfill:

```bash
# empty topics card_authorizations / card_features_rt / card_device_seen, landing, bronze.raw_card_authorizations,
# and delete the consumer group raw_landing
python generator/producer.py --topic card_authorizations --speed 0            # 8,119,499 events, in 4 chunks (RAM)
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/rt_features.py --topic card_authorizations --parallelism 4
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/device_seen.py --topic card_authorizations
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/raw_landing.py --topic card_authorizations --live   # stays on
docker compose -f infra/docker-compose.yaml --profile ml up -d push-online push-offline   # after Flink: catch up
```

## Gotchas

- The live `rt_features` job logged
  `Size of the state is larger than the maximum permitted memory-backed state. Size=5380688, maxSize=5242880` and
  looped through restarts ([drift.md](drift.md#gotchas)). Its state outgrew the default 5 MB in-memory checkpoint
  storage. The fix is checkpoint storage on S3 (`execution.checkpointing.dir: s3://lakehouse/flink/checkpoints`,
  [`infra/docker-compose.yaml`
  L342-L345](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L342-L345)).
- `raw_landing.py` started at the earliest offset, so landing the live period would have relanded 8.1M history
  events. `--from-ms` starts at a Kafka timestamp, and the always-on `--live` mode resumes from its committed offsets.
- `SparkSource(file_format=...)` accepts only csv, json, parquet or avro. A Delta table needs
  `file_format="parquet", table_format=DeltaFormat()`
  ([`fraud_features.py`
  L39-L43](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/feature_repo/fraud_features.py#L39-L43)).
- The on-demand view raised `NameError` because Feast runs it from source text without module-level helpers and
  imports, so the function must be self-contained.
- `feast apply` fails without the push-source Delta tables, because it reads the sources to infer schemas. Start
  `push-offline` first to create them.
- `feature_store.yaml` expands `${VAR}` but not `${VAR:-default}`.
- The kernel killed the bootstrap materialization at 5.7 GB, because Feast's local engine loads every row into
  pandas. `materialization: pull_latest_features: true` returns one row per card, and the bootstrap took 52 s.
- Live mode replays the history after a backfill, because bounded runs do not commit Kafka offsets. Before any
  `--live` run, move the `rt_features` and `device_seen` groups to the end of the topic.

## Limits

- The daily stats are a day behind: a payment on day L+1 sees the stats up to day L
  ([Train / serve consistency](#train--serve-consistency)).
- The push jobs deliver at least once, so a crash can write the last batch twice ([Pipelines](#pipelines)).
