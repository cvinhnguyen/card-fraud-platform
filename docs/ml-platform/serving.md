# Serving

**Status:** done; Scoring API in compose, KServe in kind, released by Jenkins from the MLflow aliases; last measured on
the 2026-10-21 run of model v1.

The serving path, the scoring half of Layer 2 in the [overview](../architecture.md#layer-2-the-ml-platform-right-panel),
decides each card authorization in real time for the card network's switch and for the agents' fraud-score MCP (Model
Context Protocol) tool ([agents.md](../llm-platform/agents.md)). The Fraud Scoring API (FastAPI) reads the card's
features from the Feast online store and gets a score from KServe, a Kubernetes model server whose image holds the
XGBoost model. It must answer approve, step_up (a one-time password, OTP, or a biometric check) or decline in
milliseconds and never fail, so when a dependency is down a fallback rule decides. One worker scores about 45 requests
a second with no fallbacks (p95 58 ms).

Code: [`services/scoring_api/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/scoring_api) ·
[`services/predictor/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/predictor) ·
[`infra/k8s/kserve-card-fraud.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/kserve-card-fraud.yaml)

```mermaid
flowchart LR
    sw["authorization switch<br/>(ml/tools/replay_scoring.py)"] -->|POST /v1/score| api["Fraud Scoring API<br/>FastAPI, compose :8000"]
    api -->|get_online_features_async| feast["Feast feature service fraud_model_v1"] --> redis[("Redis")]
    api -->|V1 predict, NodePort 31080| ks["KServe InferenceService card-fraud<br/>kind, agent :9081 + model :8080"]
    api -->|every decision| kafka["Kafka fraud_predictions<br/>record of decisions"]
    ks -.->|"CloudEvents, after the answer"| broker["Knative Broker serving/default"] -->|"Trigger drift-detector"| drift["Drift API :8002"]
```

## Model server (KServe)

[`infra/k8s/kserve-card-fraud.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/kserve-card-fraud.yaml)
defines the InferenceService `card-fraud` in namespace `serving` of kind (Kubernetes in Docker), on KServe 0.21 in
Standard mode: a plain Deployment and Service without Knative Serving (the serverless add-on), so it fits the 8 GB
machine. The predictor is a custom KServe `Model`
([`services/predictor/predictor.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/predictor/predictor.py)).
Each image holds one model version, built from the MLflow alias `production` or `challenger`
([ml_training.md](ml_training.md)), so the image tag is the running version and a rollback is the previous tag. The
response carries `model_version` and that version's `t_low` and `t_high`
([`predictor.py`
L42-L48](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/predictor/predictor.py#L42-L48)):

```python
def predict(self, payload: dict, headers: dict | None = None) -> dict:
    """Score every instance; unknown keys are ignored, missing ones are NaN."""
    names = self.booster.feature_names
    x = np.array([[np.nan if r.get(n) is None else float(r[n]) for n in names] for r in payload["instances"]],
                 dtype="float64")
    return {"predictions": self.booster.inplace_predict(x, missing=np.nan).tolist(), "model_version": self.version,
            **self.thresholds}
```

The `logger` setting adds KServe's agent sidecar on port 9081 in front of the model on 8080. The agent sends every
request and response of `card-fraud` as CloudEvents to the Knative Broker `serving/default`. NodePort 31080 targets
the agent on 9081
([`infra/k8s/nodeports.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/nodeports.yaml)).
The manifest's head, with the pull secret and the logger:

```yaml
apiVersion: serving.kserve.io/v1beta1
kind: InferenceService
metadata:
  name: card-fraud
  namespace: serving
  annotations:
    serving.kserve.io/deploymentMode: Standard
    fraud.platform/model-version: "MODEL_VERSION"   # MLflow card_fraud_xgb version (alias production)
spec:
  predictor:
    imagePullSecrets: [{name: ghcr-pull}]   # fraud-predictor is a private GHCR package (it holds the model)
    minReplicas: 1
    maxReplicas: 3
    logger:
      mode: all
      url: http://broker-ingress.knative-eventing.svc.cluster.local/serving/default   # the Broker above
```

## Fraud Scoring API

The API
([`services/scoring_api/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/scoring_api))
is the compose service `scoring-api` (profile `ml`, port 8000). It reads the card's 20 features from the Feast feature
service `fraud_model_v1`, which reads Redis and computes the on-demand ones ([feature_store.md](feature_store.md)). It
has four endpoints ([`main.py`
L52-L81](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/main.py#L52-L81)):

| Endpoint | Purpose |
|---|---|
| `POST /v1/score` | scores one authorization and returns `{auth_id, score, decision, model_version, fallback}` |
| `GET /healthz` | liveness; it never checks dependencies, so a Redis outage does not restart the API |
| `GET /readyz` | readiness: Feast and the model both answer |
| `GET /metrics` | Prometheus: requests, latency, decisions, fallbacks by cause, scores |

The API is async end to end, so one worker serves many requests while each waits on Redis or the model. The scorer
depends on two small interfaces, `FeatureSource` and `ModelSource`, and on a `PredictionLog`, so tests swap in fakes
for the real clients
([`services/scoring_api/app/main.py`
L28-L37](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/main.py#L28-L37),
[testing.md](../operations/testing.md)).

### Decision and fallback

`ThresholdPolicy` declines when `score >= t_high`, steps up when the score is `>= t_low`, and approves the rest. Each
model version has its own thresholds, because a retrained model scores differently. They are set on its validation
data: `t_low` at a 1% false positive rate (FPR, the share of legitimate payments flagged) and `t_high` at 0.1%. The
configured `T_LOW` and `T_HIGH` apply only to a model that sends none
([`services/scoring_api/app/policy.py`
L20-L37](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/policy.py#L20-L37)):

```python
    def decide(self, score: float) -> Decision:
        """Map a fraud probability to a decision."""
        if score >= self.t_high:
            return Decision.decline
        if score >= self.t_low:
            return Decision.step_up
        return Decision.approve


@dataclass(frozen=True)
class FallbackPolicy:
    """Conservative rule without a model: small payments pass, larger ones get extra authentication."""

    step_up_from_vnd: int

    def decide(self, amount_vnd: int) -> Decision:
        """Approve below the amount, step up from it; never decline without evidence."""
        return Decision.step_up if amount_vnd >= self.step_up_from_vnd else Decision.approve
```

Each stage has a time budget: 50 ms by default, 200 ms in compose. When the feature store or the model times out or
fails, `FallbackPolicy` approves payments below 2,000,000 VND (Vietnamese dong) and steps up the rest; it never
declines. The response says `fallback: true`, and `fraud_fallbacks_total{cause}` records why
([`services/scoring_api/app/scorer.py`
L58-L88](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/scorer.py#L58-L88)):

```python
async def score(self, req: ScoreRequest) -> ScoreResponse:
    """Score one authorization; falls back instead of failing."""
    feats, cause, arm, start = None, None, ab_arm(req.card_id, self.ab_percent), time.perf_counter()
    policy = None
    try:
        t0 = time.perf_counter()
        feats = await asyncio.wait_for(self.features.features(req), self.feature_timeout_s)
        STAGE.labels("features").observe(time.perf_counter() - t0)
        t0 = time.perf_counter()
        score, version, thresholds = await self.predict(feats, arm, req.auth_id)
        STAGE.labels("model").observe(time.perf_counter() - t0)
        # each model with its own cut-offs (set on its validation); the configured ones for a model without them
        policy = ThresholdPolicy(*thresholds) if thresholds else self.policy
        resp = ScoreResponse(auth_id=req.auth_id, score=score, decision=policy.decide(score),
                             model_version=version)
        SCORES.observe(score)
    except Exception as e:   # noqa: BLE001 - any failure of a dependency means: fall back
        cause = "features" if feats is None else "model"
        cause += "_timeout" if isinstance(e, TimeoutError) else "_error"
        log.warning("fallback (%s) for %s: %r", cause, req.auth_id, e)
        FALLBACKS.labels(cause).inc()
        resp = ScoreResponse(auth_id=req.auth_id, decision=self.fallback.decide(req.amount_vnd),
                             model_version="fallback", fallback=True)
    DECISIONS.labels(resp.decision.value, str(resp.fallback).lower()).inc()
    if self.prediction_log:
        record = {**req.model_dump(mode="json"), "features": feats, "fallback_cause": cause, "ab_arm": arm,
                  "latency_ms": round((time.perf_counter() - start) * 1000, 1),   # features + model, for A/B
                  "t_low": policy and policy.t_low, "t_high": policy and policy.t_high}   # None: the amount rule
        record |= resp.model_dump(mode="json")   # pragma: no mutate (every response field is JSON-native anyway)
        await self.prediction_log.send(record)
    return resp
```

### Prediction log

Every request, response and feature vector goes to Kafka `fraud_predictions`, keyed by card, without waiting for the
broker's ack. If Kafka is down, the API drops the record after at most 50 ms and keeps scoring
([`services/scoring_api/app/clients.py`
L94-L127](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/clients.py#L94-L127)).
The live Drift API does not read this topic; it gets KServe's events.

## Model release pipeline

The Jenkins job `fraud-predictor` (`services/predictor/Jenkinsfile`, [cicd.md](../operations/cicd.md)) makes the
MLflow aliases the source of truth: `production` runs as `card-fraud`, and `challenger` runs as `card-fraud-challenger`
for an A/B test. Every 15 minutes it compares each alias's version with the version its InferenceService runs.

| Stage | What it does |
|---|---|
| Changed? | a code or manifest change, or a manual run, rebuilds even if no alias moved |
| Aliases vs what runs | `production` goes to `card-fraud`; `challenger` goes to `card-fraud-challenger` only when it differs from `production` |
| Fetch models | `fetch_model.py --alias <alias>` downloads each model |
| Release check (pytest) | `test_predictor.py` checks that the model loads, scores, is the planned version and has its thresholds |
| Build + push image | `ghcr.io/cvinhnguyen/fraud-predictor:v<model version>-<commit>` |
| Sign image (cosign) | signs the image with cosign ([novel_supply_chain.md](../operations/novel_supply_chain.md)) |
| Deploy | updates the Secret `ghcr-pull` from a read-only Jenkins token (`fraud-predictor` is private on GHCR because each image holds the model; the push token never reaches the cluster), applies the manifest and waits for Ready |
| Smoke test | a predict call must answer with the released `model_version` |
| A/B split | sets `AB_PERCENT` to 10 while an approved challenger runs, else 0 ([A/B test](#ab-test-of-the-fraud-model)) |
| Remove challenger | deletes `card-fraud-challenger` once the split is off |
| Drift reference | gives the Drift API the new model's `reference_profile.json`; a failure marks the build unstable |
| post: failure or aborted | restores what each InferenceService ran before, and the split |
| Approve the A/B test | waits up to 7 days for the user `admin` to approve a new challenger |
| Start the A/B test | records who approved, then sets `AB_PERCENT` |

### Human steps

Two human steps keep real payments away from a model nobody looked at:

| Step | Where | What happens |
|---|---|---|
| Approve the A/B test | Jenkins input | Training sets `challenger` on its own, so a new challenger gets no traffic until a person approves. Jenkins records who approved |
| Promote or roll back | MLflow | Moving `production` to the challenger's version is the approval. The next check releases it and removes the challenger. A rollback moves the alias back |

Without an answer in 7 days, the build aborts with the split off. To stop a test without promoting, delete the alias
`challenger`.

## A/B test of the fraud model

The Scoring API sends a fixed share of the cards to the challenger, its own InferenceService `card-fraud-challenger`
(`infra/k8s/kserve-card-fraud-challenger.yaml`).
The split lives in the API because KServe's own canary needs Knative Serving, which this cluster does not run.

- `ab_arm(card_id)` is `crc32(card_id) % 100 < AB_PERCENT`, so a card meets the same model for the whole test.
- With `AB_PERCENT` unset or 0, there is no split.
- A challenger that fails or times out hands the request to production, so no payment loses its model decision.
- Each arm uses its own model's thresholds, and each decision log record names its arm and model for `ab_report.py`.
- The challenger has no `logger`, so the drift feed stays on production.

The API reads `AB_PERCENT` at start, so changing the split recreates `scoring-api` with a few seconds of downtime. By
hand:

```bash
AB_PERCENT=10 docker compose -f infra/docker-compose.yaml --profile ml up -d --no-deps scoring-api   # 0 turns it off
python ml/tools/ab_report.py --since 2026-11-21   # per arm and model version: decisions, decline / step-up rate, p95 latency, PR-AUC, recall
```

`ab_report.py` joins the labels in `data/drift/labels/labels.parquet` where they exist, since labels arrive late
([drift.md](drift.md)).

## First release of model v1

The runs on 2026-10-19 and 2026-10-21 used model version 1, released from the local compose registry (since replaced
by GHCR); it was Ready after 25 s with 1 predictor pod. Compose uses model v1's thresholds (`T_LOW=0.0018`,
`T_HIGH=0.058`). Scores are calibrated to the real 0.3% fraud rate, so a 0.5 cut-off would decline almost nothing.
Three payments from the first live day (2026-10-16):

| label | channel | amount (VND) | score | decision | latency |
|---|---|---:|---:|---|---:|
| fraud | ecom | 129,000 | 0.9989 | decline | 101 ms (first call) |
| legitimate | ecom | 514,000 | 0.0003 | approve | 22 ms |
| legitimate | pos | 42,000 | 0.0021 | step_up | 21 ms |

With Redis paused, the same three requests got the fallback `approve` in ~220 ms (the 200 ms feature budget).

On 2026-10-21, the first of two payments fell back because the loaded machine pushed its feature lookup past the
budget. KServe scored the second, 45,000,000 VND, at 0.2221 and declined it:

![KServe: the InferenceService and its predictor pod, a direct V1 predict call, and two Scoring API calls](../images/kserve_serving.png)

## Capacity, and a bug the first load found

The first replay, at 100 requests/s, fell back on 96% of the payments for two reasons. First, each request costs about
22 ms of CPU, mostly Feast computing on-demand features, so above about 45 requests a second requests queue past their
budget and the fallback answers:

| Concurrency | Throughput | p50 / p95 (median / 95th-percentile latency) | Fallback |
|---:|---:|---:|---:|
| 1 | 36 req/s | 25 / 41 ms | 0% |
| 2 | 45 req/s | 42 / 58 ms | 0% |
| 4 | 46 req/s | 82 / 121 ms | 0% |
| 8 | 47 req/s | 165 / 206 ms | 0% |
| 32 | 41 req/s | 757 / 950 ms | 94% |

Second, after a burst every request fell back until a restart: `asyncio.wait_for` cancelled httpx calls mid-request
and exhausted the connection pool. `ModelClient.predict` now runs the call under `asyncio.shield`, so an abandoned call
finishes and frees its connection
([`clients.py`
L68-L86](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/clients.py#L68-L86)).
`test_model_budget_does_not_cancel_the_http_call`
([`services/scoring_api/tests/test_clients.py`
L50](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/tests/test_clients.py#L50))
fails on the old code.

## Run it

You need the production model in MLflow and the kind cluster with KServe (`infra/k8s/platform.sh`). The Jenkins job
`fraud-predictor` releases on its own when an MLflow alias moves ([Model release pipeline](#model-release-pipeline)).
To release by hand, log in to GHCR, the GitHub Container Registry (`docker login ghcr.io`):

```bash
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 python services/predictor/fetch_model.py --alias production   # MLflow alias -> services/predictor/model/
img=ghcr.io/cvinhnguyen/fraud-predictor:v<version>-$(git rev-parse --short=7 HEAD)
docker build -t $img services/predictor && docker push $img
# the pull secret, from infra/.env: the token goes through files and stdin, never onto a command line
( umask 077; tok=$(grep '^GHCR_PULL_TOKEN=' infra/.env | cut -d= -f2-); usr=$(grep '^GHCR_USER=' infra/.env | cut -d= -f2-)
  printf '{"auths": {"ghcr.io": {"auth": "%s"}}}' "$(printf '%s:%s' "$usr" "$tok" | base64 | tr -d '\n')" > ghcr-pull.json )
kubectl -n serving create secret generic ghcr-pull --type=kubernetes.io/dockerconfigjson \
  --from-file=.dockerconfigjson=ghcr-pull.json --dry-run=client -o yaml | kubectl apply --server-side -f - && rm ghcr-pull.json
sed -e "s|MODEL_IMAGE|$img|" -e "s|MODEL_VERSION|<version>|" infra/k8s/kserve-card-fraud.yaml | kubectl apply -f -   # also the Broker and Trigger
```

Replace `<version>` with the MLflow registry version. To see what is live:

```bash
kubectl -n serving get isvc -o custom-columns='NAME:.metadata.name,MODEL:.metadata.annotations.fraud\.platform/model-version,IMAGE:.spec.predictor.containers[0].image'
```

## Gotchas

- The Helm chart `kserve` does not resolve in KServe 0.21 because it was renamed. Install
  `oci://ghcr.io/kserve/charts/kserve-resources` instead.

## Limits

- One worker handles about 45 requests a second ([Capacity](#capacity-and-a-bug-the-first-load-found)). More traffic
  needs more replicas behind a load balancer.
- The thresholds ship with the model, so moving them needs new MLflow tags and a new image release.
- A failing challenger waits out its own budget before production answers, so such a request can take up to twice
  `MODEL_TIMEOUT_S`.
- `auth_ts` is local time without an offset, as in training. An offset such as `+07:00` from the switch is untested
  and could shift `is_night`.
- A Kafka outage after start loses the prediction log and adds up to 50 ms to each decision.
