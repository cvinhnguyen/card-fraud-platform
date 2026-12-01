# Model training

**Status:** done; runs on Kubeflow Pipelines (KFP) in the local kind cluster (Kubernetes in Docker) and in the
notebook; last measured in the 2026-11-12 pipeline run.

Layer 2 ([ML platform](../architecture.md#layer-2-the-ml-platform-right-panel)) trains the fraud model, retrains it as
fraud changes, and keeps every model traceable to its data. The seven functions of
[`ml/fraud_ml/steps.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/steps.py)
run step by step in a notebook and unattended in the KFP pipeline `train_fraud_model`. On the test period of the
2026-10-20 notebook run, XGBoost reached PR-AUC 0.858 against 0.584 for logistic regression, with the same recall at
1% FPR (0.914) as the baseline. It stopped 90% of the frauds, and 7 of 10 of its declines were correct. The
pipeline's first model, v1, which took the `production` alias, reached 0.828 on the same test period.

Code: [`ml/fraud_ml/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/ml/fraud_ml) · [`ml/pipelines/train_fraud_model.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/pipelines/train_fraud_model.py) · [`ml/notebooks/fraud_model.ipynb`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/notebooks/fraud_model.ipynb)

```mermaid
flowchart LR
    s1["1 load labels<br/>labels as of day D (Delta time travel)"] --> s2["2 build the training set<br/>Feast point-in-time join, saved as a Delta version"]
    s2 --> s3["3 validate the data"] --> s4["4 split by time<br/>60-day gaps"]
    s4 --> s5["5 train<br/>logistic regression + distributed XGBoost"] --> s6["6 evaluate<br/>vs the baseline and production"]
    s6 -->|"passed (True or False)"| s7["7 register<br/>new MLflow version, tag passed<br/>alias challenger only if passed"]
```

Each step (`load_labels`, `get_training_data`, `validate_data`, `time_split`, `train`, `evaluate`, `register`) is a
pod in the pipeline and a function call in the notebook.
[`train_fraud_model.py`
L114-L136](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/pipelines/train_fraud_model.py#L114-L136)
wires them, passing S3 paths and the MLflow run id, never data. `validate_data` stops the run on bad input
([`steps.py`
L118-L128](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/steps.py#L118-L128)). A run
reads the labels DP2 writes ([spark_jobs.md](../data-platform/spark_jobs.md)) and the feature service
`fraud_model_v1` ([feature_store.md](feature_store.md)). It writes a version of
`s3://lakehouse/ml/training_set_fraud_model_v1`, a run in the MLflow experiment `card_fraud` and a version of the
registered model `card_fraud_xgb`.

Five classes carry the ML logic that the steps call:

| Class | File | Job |
|---|---|---|
| `TrainingDataService` | [`ml/fraud_ml/data.py` L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/data.py#L56) | Labels as of a date, Feast point-in-time join, versioned training set (Delta) |
| `FraudModelTrainer` | [`ml/fraud_ml/train.py` L27](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/train.py#L27) | Logistic-regression baseline + distributed `SparkXGBClassifier` |
| `ModelEvaluator` | [`ml/fraud_ml/evaluate.py` L30](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/evaluate.py#L30) | Thresholds on validation, test metrics, gate vs baseline and `production` |
| `ModelRegistry` | [`ml/fraud_ml/registry.py` L26](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/registry.py#L26) | MLflow logging, model versions and aliases |
| `FraudScorer` | [`services/scoring_api/app/scorer.py` L34](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/scorer.py#L34) | Request -> features -> score -> decision, fallback when KServe is down |

## Labels and the split

A label is final 60 days after the payment, once disputes have arrived. Training as of day D (`label_as_of`) reads
`gold.label_transaction` at the Delta version that `build_labels` wrote on D
([`ml/fraud_ml/data.py`
L66-L75](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/data.py#L66-L75)), so a later
retrain can rebuild exactly these labels. The last 60 days before D are immature and left out.

```text
... train ... | 60 d gap | val (60 d) | 60 d gap | test (60 d) | 60 d immature | D
```

Each gap is 60 days because a model trained up to day T is usable only from T + 60 d, when T's labels are known
([`ml/fraud_ml/split.py`
L32-L40](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/split.py#L32-L40)). The time
order keeps future fraud out of training.

Fraud is ~0.3% of payments. A hash of `transaction_id` keeps the same 2% of train-period legitimate payments in
every run, each with a sample weight of 50
([`data.py`
L105-L112](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/data.py#L105-L112)).
Validation and test keep every row, so their metrics reflect the real fraud rate.

## Features and data versioning

Each entity row has `event_timestamp = txn_ts - 1 ms` ([feature_store.md](feature_store.md) explains why). Feast's
Spark offline store joins it with the feature values valid at that instant
([`data.py`
L114-L117](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/data.py#L114-L117)).

Step 2 MERGEs the result into one Delta table with deletion vectors, which mark deleted rows in a small side file
instead of rewriting data files. Matching on `transaction_id` *and* `row_hash` means a run stores only its changed
rows, and `VERSION AS OF n` returns any run's exact training set. The later steps read the table with Spark
([`ml/fraud_ml/steps.py`
L46-L53](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/steps.py#L46-L53)), because the
`deltalake` reader refuses deletion vectors.

The MERGE, in `TrainingDataService.save_versioned`
([`data.py`
L119-L137](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/data.py#L119-L137)):

```python
def save_versioned(self, df: pd.DataFrame, path: str) -> int:
    """MERGE the run's rows into the training-set table; returns the Delta version holding exactly them.

    Rows match on the key AND a hash of every other column: an unchanged row matches and stays where it is; a
    new or changed row is inserted, a row gone (or the old copy of a changed one) is deleted. With deletion
    vectors a delete only marks the row, so a version stores the inserted rows plus small deletion-vector files.
    Without them each MERGE rewrites every file of the table (measured: all 108 files when the windows moved by
    18 days; all 3 for a 1-day shift with 15k rows changed)."""
    cols = [c for c in df.columns if c != KEY]
    # The hash is 64-bit: a collision between a row's old and new values would miss that one update.
    sdf = self.spark.createDataFrame(df).withColumn(ROW_HASH, F.xxhash64(*cols))
    keep_history(self.spark, path)
    if not DeltaTable.isDeltaTable(self.spark, path):
        sdf.write.format("delta").option("delta.enableDeletionVectors", "true").save(path)
    else:
        (DeltaTable.forPath(self.spark, path).alias("t")
         .merge(sdf.alias("s"), f"t.{KEY} = s.{KEY} AND t.{ROW_HASH} = s.{ROW_HASH}")
         .whenNotMatchedInsertAll().whenNotMatchedBySourceDelete().execute())
    return delta_version(self.spark, path)
```

The table history on 2026-10-19 has one version per pipeline run or table change:

| Version | Run (`label_as_of`) | Operation | New data written | Files rewritten | Rows inserted / deleted |
|---:|---|---|---:|---:|---:|
| 0 | 2026-10-15 | WRITE | 69.1 MB (108 files) | - | 1,070,662 / - |
| 1 | 2026-11-02 (drift retrain) | MERGE, no deletion vectors | 64.0 MB | 108 of 108 | 285,660 / 281,903 |
| 2 | one-off | add `row_hash` | 72.4 MB | 4 of 4 | - |
| 3 | 2026-11-03 | MERGE on id + hash, no deletion vectors | 72.9 MB | 3 of 3 | 15,822 / 15,592 |
| 4 | one-off | enable deletion vectors | - | - | - |
| 5 | 2026-11-04 | MERGE on id + hash, deletion vectors | 1.2 MB + 0.2 KB of deletion vectors | 0 | 15,786 / 15,809 |

Version 5 stored just the 1.5% of rows that changed, 60x less than version 3, which ran without deletion vectors.
MLflow logs the version of every input table next to the training-set version
([`steps.py`
L82-L86](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/steps.py#L82-L86)), so one run
id points to its exact data.

## Models

`FraudModelTrainer` in
[`ml/fraud_ml/train.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/train.py)
fits both models:

| Model | Why |
|---|---|
| Logistic regression (median impute, scaler, `class_weight=balanced`) | simple, explainable baseline: the bar XGBoost must clear |
| XGBoost (`xgboost.spark.SparkXGBClassifier`, `num_workers=2`) | non-linear, handles NaN natively; the model that gets served |

In the KFP `train` step, the pod is the Spark driver with 2 executor pods. `SparkXGBClassifier(num_workers=2)` trains
one model with two workers, each on a shard of the rows, which share gradient statistics after every round
([`ml/fraud_ml/spark.py`
L36-L48](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/spark.py#L36-L48)).

Validation is the early-stopping set: training stops after 30 rounds without a gain in PR-AUC, the area under the
precision-recall curve
([`train.py`
L21-L23](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/train.py#L21-L23)).
Since 2026-11-12, `best_trees` cuts the saved booster (the trained XGBoost model) at the best round. The weight of
50 on the downsampled negatives keeps probabilities on the real fraud rate.

`FraudModelTrainer.fit_xgboost` sorts and then shuffles the rows with a fixed seed, so the same training set gives
the same booster
([`train.py`
L41-L60](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/train.py#L41-L60)):

```python
def fit_xgboost(self, spark, train: pd.DataFrame, val: pd.DataFrame) -> xgb.Booster:
    """Distributed XGBoost on Spark over train + val (val only as the early-stopping set)."""
    from xgboost.spark import SparkXGBClassifier
    cols = [*self.features, LABEL, WEIGHT, "is_val"]
    # Sorted, then shuffled with a fixed seed. The point-in-time join returns rows in any order. The row order
    # decides which worker gets which row, and subsample draws by position within a worker, so the same rows in
    # another order gave another booster (best iteration 93 vs 28 on one test set). The shuffle is needed because
    # xgboost.spark builds the DMatrix per Arrow batch, and a batch without any training row fails (KeyError
    # 'values' with a feature-column list). In train-then-val order the later batches held val rows only.
    data = (pd.concat([train.assign(is_val=False), val.assign(is_val=True)], ignore_index=True)
            .sort_values(KEY, ignore_index=True)
            .sample(frac=1, random_state=self.seed, ignore_index=True)[cols])
    data[self.features] = data[self.features].astype("float64")   # NaN = missing for XGBoost
    sdf = spark.createDataFrame(data).repartition(self.num_workers)
    clf = SparkXGBClassifier(features_col=self.features, label_col=LABEL, weight_col=WEIGHT,
                             validation_indicator_col="is_val", num_workers=self.num_workers,
                             random_state=self.seed, **self.xgb_params)
    booster = self.best_trees(clf.fit(sdf).get_booster())
    booster.feature_names = list(self.features)
    return booster
```

## Evaluation and promotion

`ModelEvaluator`
([`ml/fraud_ml/evaluate.py`
L29-L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/evaluate.py#L29-L56))
sets the thresholds, computes the test metrics and decides whether the new model passed:

| Output | Rule |
|---|---|
| `t_high` (decline) | score above which 0.1% of legitimate validation payments fall |
| `t_low` (step-up: ask for a one-time password, OTP) | score above which 1% of legitimate validation payments fall |
| metrics on test | PR-AUC, ROC-AUC, recall at 1% FPR (false positive rate: the share of legitimate payments flagged), decline precision / recall, decline and step-up rates |
| `passed` | no production model yet, or PR-AUC gain >= 0.005 and recall at 1% FPR not worse than production's on the same test period |

Production is rescored on the new test period, because an old score came from easier or harder months
([`steps.py`
L213-L224](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/steps.py#L213-L224)).

`register` runs for every model
([`ml/fraud_ml/registry.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/registry.py)).
It logs the booster as a version tagged with its thresholds, test PR-AUC and `passed`. Only a passed model gets the
alias `challenger`, and a rejected one stays available to inspect.

The first model that passes also takes `production`. After that a person promotes a model by moving `production`,
after an A/B test on 10% of the cards ([serving.md](serving.md#model-release-pipeline)). The unit test
[`ml/jobs/tests/test_registry.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/tests/test_registry.py)
checks this flow on a throwaway MLflow file store. The version behind `production` runs in the KServe image
`fraud-predictor`, which the Scoring API calls.

`evaluate` also writes the drift reference `reference_profile.json`
([`steps.py`
L233-L240](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/steps.py#L233-L240)): the
validation period's decile edges for every input and the score ([drift.md](drift.md)).

## Step sizing on kind

The pipeline runs in namespace `kubeflow` on one 7.75 GiB kind node, where KFP's own pods request 3.5 GiB. Every
step requests 1 GiB and runs alone, with its own limit
([`train_fraud_model.py`
L123-L136](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/pipelines/train_fraud_model.py#L123-L136)).
[Gotchas](#gotchas) explains how the limits were found:

| Step | Limit | Holds |
|---|---|---|
| 1 load_labels | 3 GiB, 2 CPU | `local[2]` Spark, 2g driver |
| 2 get_training_data | 6 GiB, 2 CPU | `local[2]` Spark (2g heap) + the 1.07M-row result in pandas |
| 3 validate / 4 time_split | 4 GiB | the training set read with Spark into pandas |
| 5 train | 3 GiB + 2 executor pods of 1408 MiB | Spark driver (1g) + train/val in pandas; the executors are the XGBoost workers |
| 6 evaluate | 3 GiB | val + test in pandas, 3 models scored |
| 7 register | 2 GiB | test sample, MLflow upload |

## Releases (CI/CD)

The Jenkins job `training-pipeline` ([`ml/pipelines/Jenkinsfile`](../../ml/pipelines/Jenkinsfile)) builds the code
image and releases the pipeline on every change to the ML code. The git short sha names everything in a release:

| Stage | What it does |
|---|---|
| Unit tests | Runs the registry, training and pipeline tests in the ml image's test stage |
| Build + push image | Pushes the public image `ghcr.io/cvinhnguyen/fraud-ml-train:<sha>`, which kind pulls without a secret |
| Pipeline version | Compiles the pipeline on the `<sha>` image and uploads it as version `<sha>` |
| Check version | Checks through the KFP API that every container uses the `<sha>` image |
| Release to Airflow | Sets the Variable `train_release` to `{"pipeline_id", "version_id", "version", "image"}` |

The daily drift DAG `drift_monitoring` starts a run when live data drifts or the model gets worse
([drift.md](drift.md)). It runs the version in `train_release`. The Variable moves last, so a failed build leaves
it alone. To roll back, set it to an older version's JSON from its Jenkins log.

```bash
docker exec airflow-scheduler airflow variables get train_release   # the version the drift DAG starts
```

Step 1 tags the MLflow run with `ml_image` and `kfp_run_id`, so every model traces back to its image and KFP run.

## Notebook run on 2026-10-20 (`label_as_of` 2026-10-15)

The final notebook run is MLflow run `9ae007ce`. It used 20 features and 7.5M mature labelled payments, 22,552 of
them frauds.

| Split | Window | Rows | Frauds | Fraud rate |
|---|---|---:|---:|---:|
| train (negatives downsampled to 2%, weight 50) | 2024-01-01 .. 2025-12-18 | 128,905 | 16,875 | 13.1% |
| val | 2026-02-17 .. 2026-04-17 | 470,985 | 1,429 | 0.30% |
| test | 2026-06-17 .. 2026-08-15 | 470,772 | 1,426 | 0.30% |

The point-in-time join of 1,070,662 entity rows took 294 s, and XGBoost (2 workers) trained in 56 s. Step 5 saves
both models:

```text
models/baseline_logreg.joblib  3 KB
models/xgboost.joblib  941 KB
models/xgboost.json  1413 KB
reloaded booster gives the same scores: True
```

| Test period | XGBoost | Logistic regression |
|---|---:|---:|
| PR-AUC | 0.858 | 0.584 |
| ROC-AUC | 0.9875 | 0.9861 |
| recall at 1% FPR | 0.914 | 0.914 |
| decline (`t_high` = 0.057): precision / recall | 0.72 / 0.90 | 0.66 / 0.64 |
| share of payments declined / stepped up | 0.38% / 0.95% | 0.29% / 0.99% |

ROC-AUC and recall at 1% FPR are almost equal, so PR-AUC and the decline row decide. XGBoost stops 90% of the frauds
with 7 of 10 declines correct, while the baseline stops 64%.

XGBoost's decisions on the test period:

| decision | legitimate | fraud |
|---|---:|---:|
| approve | 464,380 | 123 |
| step_up (OTP) | 4,459 | 26 |
| decline | 507 | 1,277 |

The notebook registers nothing; only the pipeline does.

### Reproducible booster

Earlier runs on the same rows disagreed, with PR-AUC from 0.807 to 0.853, because the join returns rows in no fixed
order and `subsample = 0.8` draws by position inside a worker. `fit_xgboost` now sorts by `transaction_id` before its
seeded shuffle, and the run above, executed twice, wrote the same `xgboost.json` (sha1 `ad71740e`).

## Pipeline run on 2026-10-19 (KFP run `40045db3`, MLflow run `b44bee95`)

This run used the same `label_as_of` as the notebook and took 16 minutes end to end:

| Step | Pod time | Result |
|---|---:|---|
| 1 load_labels | 2 min 23 s | 128,905 / 470,985 / 470,772 entity rows (train / val / test) |
| 2 get_training_data | 7 min 37 s | training set version 0, 1,070,662 rows |
| 3 validate_data | 22 s | 0 failed checks |
| 4 time_split | 15 s | 3 parquet files |
| 5 train | 1 min 23 s | driver pod + 2 executor pods (the XGBoost workers); best iteration 14 |
| 6 evaluate | 30 s | `passed = True` (no production model yet) |
| 7 register | 19 s | `card_fraud_xgb` version 1, aliases `challenger` and `production` (first run) |

| Test period | XGBoost v1 | Logistic regression |
|---|---:|---:|
| PR-AUC | 0.828 | 0.584 |
| ROC-AUC | 0.987 | 0.986 |
| recall at 1% FPR | 0.914 | 0.914 |
| decline (`t_high` = 0.0579): precision / recall | 0.72 / 0.88 | 0.66 / 0.64 |
| share of payments declined / stepped up | 0.37% / 0.94% | 0.29% / 0.99% |

| decision | legitimate | fraud |
|---|---:|---:|
| approve | 464,470 | 122 |
| step_up (OTP) | 4,391 | 49 |
| decline | 485 | 1,255 |

The top features by gain are `is_otp`, `is_new_device`, `ecom_ratio_90d`, `days_since_card_issue` and
`distinct_merchants_30d`. The `train` pod's log and the cluster show the two XGBoost workers:

```text
[KFP Executor 2026-10-19 20:07:38,495 INFO]: Running xgboost-3.2.0 on 2 workers with ...
[KFP Executor 2026-10-19 20:08:30,585 INFO]: Finished xgboost training!

$ kubectl get pods -n kubeflow -l spark-role=executor
train-xgboost-exec-1   1/1   Running   0     6s
train-xgboost-exec-2   1/1   Running   0     4s
```

The evening runs of the same day came before the always-register step, so `ce0b680c`, which did not pass, has no
version:

| Run | `label_as_of` | Evaluation result | Registered |
|---|---|---|---|
| `40045db3` | 2026-10-15 | passed (no production yet) | v1, `production` + `challenger` |
| `ce0b680c` | 2026-11-02 (drift retrain) | PR-AUC 0.883 vs 0.844, but recall at 1% FPR 0.9275 < 0.9283: not passed | - |
| `d290160e` | 2026-11-03 | 0.879 vs 0.846, recall 0.9316 >= 0.9301: passed | v2 `challenger` |
| `dc392583` | 2026-11-04 | 0.873 vs 0.846: passed | v3 `challenger` |

`production` stays on v1 until a person moves it:

![MLflow registry: card_fraud_xgb version 1 with aliases challenger and production, tags t_low / t_high / test PR-AUC](../images/mlflow_registry.png)

The pipeline's MLflow run carries the KFP run id as a tag:

![MLflow run of the pipeline: metrics, kfp_run_id tag, registered model](../images/mlflow_pipeline_run.png)

Its parameters record the Delta version of every input table and of the training set (`training_set.version`):

![MLflow run parameters: data versions, split windows, training set path and version, XGBoost parameters](../images/mlflow_data_versions.png)

These boosters still depended on the join's row order ([reproducible booster](#reproducible-booster)).

## Pipeline run on 2026-11-12 (KFP run `c9e6a2bd`)

This first run with the always-register step (`label_as_of` 2026-11-08) shows all 7 steps green. The new model gained
0.029 PR-AUC over production (0.8712 against 0.8424) but lost recall at 1% FPR (0.9265 against 0.9287), so version 4
got `passed=False` and no alias:

![KFP run graph of 2026-11-12: load-labels, get-training-data, validate-data, time-split, train, evaluate and register all succeeded, register without a condition, metrics artifact](../images/kfp_run_graph.png)

Five attempts failed that day before the 32-minute success: an old label day, a DNS error at start-up, a second Spark
worker that did not fit, and two OOMKills of step 2 at 5 GiB. [Gotchas](#gotchas) covers all but the DNS error:

![KFP runs list of 2026-11-12: five failed train_fraud_model attempts, the successful run of 32 minutes, the October runs and the failed drift-retrain-2026-11-02](../images/kfp_runs.png)

## Run it

The notebook needs the `ml` profile. The pipeline needs kind with KFP and the code image on GitHub Container Registry
([Releases](#releases-cicd)):

```bash
# notebook (compose profile ml; token = JUPYTER_TOKEN in infra/.env)
docker compose -f infra/docker-compose.yaml --profile ml up -d notebook      # http://127.0.0.1:8899
# pipeline (kind cluster with Kubeflow Pipelines: infra/k8s/up.sh + infra/k8s/platform.sh)
kubectl -n kubeflow port-forward svc/ml-pipeline 8888:8888 &
KFP_HOST=http://127.0.0.1:8888 python ml/pipelines/train_fraud_model.py --run --label-as-of 2026-11-08
# label_as_of = day D: load_labels reads the gold.label_transaction version that the DP2 gold run wrote on D (or the
# last one before D). Both tables keep 365 days of versions; before that fix a day older than 7 days failed with
# DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION (see Gotchas).
python ml/pipelines/train_fraud_model.py --compile    # only writes ml/pipelines/train_fraud_model.yaml (drift DAG fallback before any release)
```

## Gotchas

- Step 1 got S3 `403 Forbidden`: in a pod, `seaweedfs` resolves to KFP's own SeaweedFS Service. The network alias
  `lakehouse-s3` names the lakehouse SeaweedFS
  ([`infra/docker-compose.yaml` L111-L115](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L111-L115)).
- Step 1 crawled for 50+ min with `local[2]` Spark on 1 CPU / 2 GiB; it now has 2 CPU / 3 GiB and a 2g driver.
- Step 2 stayed `Pending: Insufficient memory`, because without a request Kubernetes reserves the whole limit; it
  requests 1 GiB and keeps the limit.
- Step 2 was `OOMKilled` at 4.5 GiB, because `spark.createDataFrame(pandas)` without Arrow pickles each row; the fix
  is `spark.sql.execution.arrow.pyspark.enabled=true`
  ([`spark.py` L27-L28](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/spark.py#L27-L28)).
- Step 2 thrashed at a 4.5 GiB limit (a 2g-heap JVM at 2.9 GB RSS plus the 1.8 GB pandas result) and was `OOMKilled`
  at a 5 GiB limit on 2026-11-12, because its peak sits right at 5 GiB. It now has a 6 GiB limit and a 1 GiB request
  ([`steps.py` L97-L99](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/steps.py#L97-L99));
  the heap stays at 2g because 1500m hit `OutOfMemoryError: Java heap space` on a run with 0.35% more rows.
- Step 3 failed with `DeltaProtocolError: ... reader features: {'deletionVectors'}`, because `deltalake` cannot read
  deletion vectors; the validate and split steps read with Spark.
- Without deletion vectors, MERGEs rewrote every file with a matched or deleted row (copy-on-write), all 108 when the
  windows moved 18 days. Deletion vectors and the match on id + `row_hash` fixed it
  ([Features and data versioning](#features-and-data-versioning)).
- Evaluate failed with `Failed to download 1 chunk(s) for MLmodel`: MLflow 3 presigns URLs for `seaweedfs:8333`,
  which in a kind pod is KFP's SeaweedFS. The fix is `MLFLOW_S3_ENDPOINT_URL=http://lakehouse-s3:8333`
  ([`infra/docker-compose.yaml` L676-L678](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L676-L678)).
- Step 1 failed with `DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION` for an old
  `label_as_of`: Delta refuses time travel past `deletedFileRetentionDuration` (7 days by default). `build_labels.py`
  and `fraud_ml.data.keep_history` set it and `logRetentionDuration` to 365 days.
- Step 5 failed with `BarrierJobSlotsNumberCheckFailed` and executor 2 with `Insufficient memory`, because the train
  step, 2 executors and KFP's requests overflow the node when other namespaces are up. Scale Layer 3 down and drop
  KFP's visualization server.
- The notebook's first run failed with `KeyError: 'values'`, because `xgboost.spark` fails on an Arrow batch without
  training rows; the rows are now shuffled first.

## Limits

- The pipeline runs on the single 7.75 GiB kind node, so only one run at a time fits
  ([Step sizing on kind](#step-sizing-on-kind)).
- A new fraud pattern reaches training late. Labels are final only after 60 days, and the split puts the newest
  training payment about 300 days before `label_as_of` ([Labels and the split](#labels-and-the-split),
  [drift.md](drift.md#limits)).
