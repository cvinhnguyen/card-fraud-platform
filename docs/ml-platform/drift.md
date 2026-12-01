# Drift: simulation, detection, retraining

**Status:** done with limits; Drift API in compose fed by Knative Eventing in kind, daily check on Airflow, retraining
on Kubeflow in kind; last measured on the 2026-11-12 event feed run.

A fraud model loses accuracy when fraud or customer behaviour changes, so Layer 2 watches it in two ways (the brown M
arrows of the [overview diagram](../architecture.md#layer-2-the-ml-platform-right-panel)). The Drift API measures input
drift live on every scored payment as a PSI (population stability index: how far a feature's distribution moved from
training). A daily Airflow DAG (a scheduled pipeline) measures accuracy against ground-truth labels and starts
retraining on Kubeflow Pipelines (KFP) when it drops. On a generated live month with concept drift, the daily check saw
PR-AUC (area under the precision-recall curve) fall from 0.87 to 0.28 while every input PSI stayed under 0.03, and it
started a training run.

Code: [`generator/generate_drift.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/generate_drift.py) ·
[`services/drift_api/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/drift_api) ·
[`infra/k8s/kserve-card-fraud.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/kserve-card-fraud.yaml)
(payload logger, Broker, Trigger) ·
[`ml/jobs/drift_job.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/drift_job.py) ·
[`pipelines/airflow/dags/drift_monitoring.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/drift_monitoring.py)

```mermaid
flowchart LR
    api["Scoring API (compose)"] -->|"POST :predict"| np["NodePort 31080"]
    np --> agent["KServe agent :9081 (sidecar)"] --> model["model :8080"]
    agent -.->|"CloudEvents, after the answer"| broker["Broker default (serving)"]
    broker --> trigger["Trigger drift-detector"] -->|"POST /v1/inference-events"| drift["Drift API (compose)"]
```

## The live period

The generator continues the 2-year history, which ends on 2026-10-15, with the same customers, cards and devices
([`generate_drift.py`
L36-L47](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/generate_drift.py#L36-L47)).
The live period runs from 2026-10-16 to 2026-11-15 and holds data drift (the inputs change) and concept drift (the
link between the inputs and fraud changes):

| Phase | Days | Kind | What changes |
|---|---|---|---|
| normal | 2026-10-16 to 2026-10-25 | none | same as history |
| `fraud_shift` | from 2026-10-26 | concept drift | Fraud rings pay from the victim's own phone (malware), so 60% of e-commerce (ecom) frauds use a known device and `is_new_device`, the model's second strongest feature, fades. The fraud rate rises from 0.3% to 0.5%. |
| `sale_season` | 2026-11-09 to 2026-11-12 (the 11/11 shopping festival) | data drift | volume x2, online share x2, amounts x1.6; fraud behaviour stays the same |

The `drift:` block of `generator/config.yaml` defines the phases
([config.yaml L99-L114](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/config.yaml#L99-L114)).
The generator writes the authorization stream, the core-banking export and the ground-truth `labels/` to
`data/drift/`
([`generate_drift.py` L9-L16](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/generate_drift.py#L9-L16)),
and `--upload` puts the export and labels on S3 for the nightly Layer 1 pipelines
([airflow.md](../data-platform/airflow.md)).

The generator produced 279,915 payments on 2026-10-19:

| Phase | Days | Payments / day | Ecom share | Avg amount (VND) | Fraud rate | Frauds | of which on a known device |
|---|---:|---:|---:|---:|---:|---:|---:|
| normal | 10 | 7,989 | 71.7% | 429,369 | 0.30% | 236 | 0 |
| `fraud_shift` | 17 | 7,982 | 72.2% | 430,354 | 0.52% | 705 | 383 |
| `sale_season` + `fraud_shift` | 4 | 16,083 | 83.6% | 651,068 | 0.53% | 343 | 201 |

On `fraud_shift` days the inputs stay normal while the fraud rate almost doubles: concept drift with no visible data
drift. The sale days move every input.

## Real-time detection (Drift API)

The Drift API
([`services/drift_api/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/drift_api)),
compose service `drift-api` (profile `ml`, port 8002), uses KServe's standard detector setup, so scoring never waits
on it. The KServe agent that `spec.predictor.logger` adds to the InferenceService `card-fraud` posts two CloudEvents
with the same `ce-id` per call, and Trigger `drift-detector` delivers them to
`http://drift-api:8000/v1/inference-events`. The Drift API counts features and scores and never matches the pair.

How the counts become a PSI:

- The reference is the production model's `reference_profile.json`: decile edges and the row share per bin for each
  input and the score, plus a `missing` bin so a feature that suddenly goes NULL shows drift too.
  [`services/predictor/fetch_model.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/predictor/fetch_model.py)
  must fetch it before `drift-api` starts, or compose mounts an empty directory in its place.
- The live counts are one Redis hash per minute and input (`drift:<minute>:<input>`), kept for 6 h, so replicas keep
  no state
  ([`services/drift_api/app/store.py`
  L24-L35](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/drift_api/app/store.py#L24-L35)).
- `GET /v1/drift` sums the last 15 minutes and updates the gauges `drift_psi{input}`. A PSI up to 0.1 is stable, up to
  0.25 moderate, and above 0.25 major; below `MIN_EVENTS` (100) events an input reports `too_few_events`
  ([`main.py` L114-L128](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/drift_api/app/main.py#L114-L128)).

The PSI of one input, with a floor `EPS = 1e-4` for empty bins
([`services/drift_api/app/psi.py`
L24-L34](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/drift_api/app/psi.py#L24-L34)):

```python
def psi(reference: dict[str, float], live: dict[str, int]) -> float | None:
    """PSI of live counts against reference shares (same bin labels); None without live data."""
    total = sum(live.values())
    if total == 0:
        return None
    out = 0.0
    for b in set(reference) | set(live):
        e = max(reference.get(b, 0.0), EPS)
        a = max(live.get(b, 0) / total, EPS)
        out += (a - e) * math.log(a / e)
    return out
```

### Event feed run on 2026-11-12

With Kafka and Flink off, the first 150 authorizations of 2026-11-03 went to `POST /v1/score` at 10 per second:

| Check | Result |
|---|---|
| Scoring API | 150 scored, 1 fallback (`model_timeout`) |
| KServe agent log | 309 x `Sent with status code 202` (150 pairs, plus 9 events from readiness checks) |
| Broker ingress and filter logs | no error lines |
| `drift_events_total` | `request` 150, `response` 150 |
| Rejected events | 0 |
| `GET /v1/drift` | a PSI for all 21 inputs, `live_count` 150 each |

Every event arrived. The PSI values say nothing about the model here, because with Flink off the realtime features
were stale (PSI 14 to 16). The feed costs 9 Knative Eventing pods (514 MiB of memory requests) and an agent sidecar
(100 MiB requested). The agent adds about 1 ms of latency at p50 (the median) and 2.5 to 4.5 ms at p99, against a
model budget of 200 ms.

### Replay run on 2026-10-19

The live days from 2026-10-16 to 2026-11-03 went through Kafka, Flink and Feast, and four of them were also scored
([commands](#replay-the-live-days)): 32,017 decisions at 30 requests/s, with 34 fallbacks. The Drift API's window is
wall-clock time, so
[`ml/tools/drift_by_day.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/tools/drift_by_day.py)
regroups the decisions by payment day with the same PSI code and joins the ground truth. A day plays in ~270 s,
faster than the feature path, so the realtime `*_now` features read low
([`ml/tools/replay_scoring.py`
L5-L10](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/tools/replay_scoring.py#L5-L10)).

| Day | Phase | Payments | Frauds | Live PR-AUC | Largest input PSI |
|---|---|---:|---:|---:|---|
| 2026-10-19 | normal | 8,021 | 22 | 0.902 | `days_since_last_active` 0.81; every other input < 0.03 |
| 2026-11-03 | `fraud_shift` | 7,935 | 48 | 0.293 | `days_since_last_active` 4.88; every other input < 0.03 |

The inputs of 2026-11-03 look like those of 2026-10-19, but PR-AUC falls from 0.90 to 0.29: concept drift, as
designed. `days_since_last_active` drifts because DP3 did not run during the replay; in production, an alert on it
means the nightly DP3 or materialize did not run. The sale days were not replayed, and 2026-10-18 and 2026-10-27 are
left out ([Gotchas](#gotchas)).

## Daily check with labels

Concept drift needs labels. Every day, the Airflow DAG `drift_monitoring` (profile `orch`,
[`drift_monitoring.py`
L23-L49](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/drift_monitoring.py#L23-L49))
runs
[`drift_job.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/drift_job.py)
on the last 7 days. The job joins the ground truth (`s3://lakehouse/ml/ground_truth/labels.parquet`) to point-in-time
features from the Feast offline store ([feature_store.md](feature_store.md)). It scores the rows with the model behind
the MLflow alias `production`, then logs PR-AUC, recall at 1% FPR (false positive rate), the fraud rate and every
input's PSI to the MLflow experiment `card_fraud_monitoring`.

The job branches to retraining when any PSI is above 0.25 (`drift_psi_threshold`), or when the PR-AUC fell more than
0.05 (`drift_pr_auc_drop`) below the model's own test PR-AUC
([`drift_job.py`
L73-L77](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/drift_job.py#L73-L77)).
`trigger_retraining` then starts the KFP pipeline `train_fraud_model` ([ml_training.md](ml_training.md)) as the run
`drift-retrain-<ds>`. The simulated labels are known at once. In production they take 60 days to mature, so the daily
check lags by that much; PSI does not.

A retrained model that passes the gate follows the release steps in [serving.md](serving.md#model-release-pipeline).

### A normal week and a fraud_shift week

On 2026-10-19 one DP1 to materialize chain ran for ds = 2026-11-03 in 16 minutes ([commands](#live-days-on-airflow)).
`drift_monitoring` then checked two windows:

| `ds` | Window | Rows | Fraud rate | PR-AUC (test 0.828) | recall at 1% FPR | Worst input PSI | Branch |
|---|---|---:|---:|---:|---:|---|---|
| 2026-10-22 | 2026-10-16 to 2026-10-22, normal | 56,025 | 0.31% | 0.869 | 0.966 | 0.019 `days_since_card_issue` | `no_drift` |
| 2026-11-02 | 2026-10-27 to 2026-11-02, `fraud_shift` | 55,850 | 0.52% | 0.277 | 0.369 | 0.022 `days_since_card_issue` | `trigger_retraining` |

Only the PR-AUC drop sent 2026-11-02 to retraining. MLflow experiment `card_fraud_monitoring` shows PR-AUC falling
from 0.87 to 0.28:

![MLflow card_fraud_monitoring: PR-AUC 0.87 for the 10-22 window, 0.28 for 11-02; fraud rate up; PSI of amount ~0](../images/mlflow_monitoring.png)

In Airflow, the 2026-11-02 run branched to `trigger_retraining`:

![Airflow drift_monitoring 2026-11-02: compute_drift, then decide, then trigger_retraining](../images/airflow_drift_1102.png)

It submitted the KFP run `drift-retrain-2026-11-02`
([`drift_monitoring.py`
L39-L59](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/drift_monitoring.py#L39-L59)),
which completed on its second try ([ml_training.md](ml_training.md#gotchas)):

| Test period of 2026-11-02 (same rows for both) | Retrained challenger | Production v1 |
|---|---:|---:|
| PR-AUC | 0.883 | 0.844 |
| recall at 1% FPR | 0.9275 | 0.9283 |

The result was `passed = False`: PR-AUC gained 0.039, but recall at 1% FPR fell by 0.0008, and the promotion rule
allows no recall loss. The model is kept as a version tagged `passed=False` without an alias
([ml_training.md](ml_training.md#evaluation-and-promotion)), and a person can still move `production` to it.

## Run it

You need the production model in MLflow, the `ml` profile, and Airflow (`orch`) for the daily check.
`infra/k8s/platform.sh` installs Knative Eventing, and the Broker and Trigger come with the model server
([serving.md](serving.md)).

```bash
python generator/generate_drift.py --upload                      # live period -> data/drift/; export + labels to S3
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 python services/predictor/fetch_model.py --alias production   # model + reference_profile.json, before drift-api starts
docker compose -f infra/docker-compose.yaml --profile ml up -d drift-api
kubectl get trigger drift-detector -n serving                     # READY True, subscriber http://drift-api:8000/...
curl -s http://127.0.0.1:8002/v1/drift                            # PSI per input over the last 15 minutes
docker exec airflow-scheduler airflow dags test drift_monitoring <ds>   # daily check with labels on the 7 days up to ds
```

Replace `<ds>` with the day to check (`YYYY-MM-DD`).

### Replay the live days

```bash
python ml/tools/replay_scoring.py --from-day 2026-10-18 --rate 30 --concurrency 8 --max-lag 300 \
    --score-days 2026-10-18,2026-10-19,2026-10-27,2026-11-03     # the other days go to Kafka only
python ml/tools/drift_by_day.py --days 2026-10-19,2026-10-27,2026-11-03
```

### Live days on Airflow

Loads are incremental, so one run for ds = 2026-11-03 loads every live export up to that day. DP2, DP3 and
`feast_materialize` now run on Airflow dataset events ([airflow.md](../data-platform/airflow.md)); these commands use
the old layout.

```bash
docker exec airflow-scheduler airflow dags test dp1_source_to_bronze 2026-11-03   # then DP2 -> DP3 -> materialize (then: trigger tasks)
docker exec airflow-scheduler airflow dags test drift_monitoring 2026-10-22
docker exec airflow-scheduler airflow dags test drift_monitoring 2026-11-02
```

## Gotchas

On the replay:

- Checkpoints failed past 5 MB of state: live `rt_features` checkpointed into JobManager memory. Checkpoint storage is
  now on S3 ([feature_store.md](feature_store.md)).
- 2026-10-27 was scored with features ~3 days stale (PR-AUC 0.34) because Flink was behind. `--max-lag` now waits
  until Flink is within 300 events of the topic end.
- 2026-10-18 was scored with its own authorizations already online: a first try at 100/s kept producing after scoring
  fell behind. The day is left out; tag test traffic and keep it out of drift statistics.

On Airflow:

- A DP1 backfill for 2026-11-03 deadlocked, because the live period is after the machine clock.
  `AIRFLOW__SCHEDULER__ALLOW_TRIGGER_IN_FUTURE`
  ([`infra/docker-compose.yaml`
  L62-L66](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L62-L66))
  lets the scheduler run triggered DAGs (today only `rag_ingest` needs it); the daily DAGs `dp1_source_to_bronze` and
  `drift_monitoring` run in-process as `airflow dags test <dag> <ds>`.
- DP1 failed its own validation: the load took folders up to ds (`data_interval_end`), the check wanted `ds + 1`.
  Sensor and load now use `macros.ds_add(ds, 1)`
  ([`pipelines/airflow/dags/dp1_source_to_bronze.py`
  L49-L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py#L49-L56)).
- `trigger_retraining(host, ds)` failed because Airflow reserves `ds`. The parameter is now `label_as_of`.
- The drift job's Spark session needs the Hive metastore up, because the shared `spark-defaults.conf` sets the Hive
  catalog.

On the event feed:

- If NodePort 31080 points at the model's 8080, calls work but nothing is logged. Point it at 9081
  ([`infra/k8s/nodeports.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/nodeports.yaml)).
- Events arrived late and some counted twice: the broker read an answer with a body as a broken reply and retried up
  to 10 times. The endpoint now answers `202` with an empty body.
- Two events were rejected every 15 seconds: the Scoring API's readiness check is a logged GET. The endpoint now
  accepts it and counts nothing.
- Every predictor call counts, so keep benchmarks and manual tests off the production InferenceService.

## Limits

- The label delay limits retraining. Training uses only payments whose label is final, and for `label_as_of`
  2026-11-02 the training period ends about 300 days earlier (`ml/fraud_ml/split.py`), so retraining cannot fix the
  `fraud_shift` drift until its labels mature. In this simulation, where labels are known at once, the daily check
  reports it in the week it starts.
- The Broker's in-memory channel loses events when its dispatcher restarts, or after 10 retries while the Drift API is
  down; a Kafka-backed broker would fix this. Kafka `fraud_predictions` stays complete, and
  `ml/tools/drift_by_day.py` can compute the PSI from it.
