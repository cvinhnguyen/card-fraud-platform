# Architecture

Layer 1 of the platform turns the bank's card data into features, Layer 2 trains, serves and watches the fraud model,
and Layer 3 answers the support staff's card questions with agents. Five pictures describe it, from the most general
to the most detailed; start with the overview.

| View | Question it answers | Boxes are |
|---|---|---|
| [Overview](#overview) | What does the platform do, and how do the parts hand data to each other? | jobs, services and stores; each pipeline framed with its tasks |
| [System diagram, Layers 1 and 2](#system-diagram-layers-1-and-2) | Which unit sends which data to which unit? | deployable units (compose containers, Kubernetes workloads) |
| [System diagram, Layer 3](#system-diagram-layer-3) | The same for the agents, the gateway and the model servers | deployable units |
| [Deployment](#deployment) | Where does each unit run, on which port? | containers, Kubernetes workloads and host processes |
| [CI/CD](#cicd) | How does a new version reach the platform, and what happens when it is bad? | each Jenkins pipeline as its steps |

## Business domain

The bank must score every card authorization for fraud in real time, and train and monitor the model on history.
Fraud shows up as card payments the cardholder did not make and as account takeovers in the mobile app. The data
comes from other departments:

| Source | Owner | How it arrives | Problems it brings |
|---|---|---|---|
| Customers, accounts, cards, merchants, disputes | core banking (Postgres) | DP1 reads it over JDBC (Java Database Connectivity) | SCD2 history (slowly changing dimension type 2: every past version kept); province names before and after the 2025-07-01 reorganization (63 -> 34 units) |
| Settled transactions | core banking nightly export (files on S3) | DP1 loads the new export folders | 2% duplicates; auth columns added on 2024-07-01; merchant skew |
| Card authorizations | card network, through the bank's authorization switch | Kafka `card_authorizations` | late events from offline POS (point-of-sale) terminals; retry duplicates |
| App events | mobile app | Kafka `app_events` | events out of order within a session |
| Fraud labels | disputes, reported days to weeks later | DP2 writes `gold.label_transaction` | label delay |
| Card documents (terms, fees, disputes, FAQ) | product and legal teams | markdown files in `s3://bank-documents` | must be searchable by meaning |

All data is synthetic (`generator/`), with every problem injected at a measured rate
([docs/data-platform/data_characteristics.md](data-platform/data_characteristics.md)).

Words the docs use:

| Word | Means |
|---|---|
| Zone | a stage of the data in the lakehouse: bronze (raw copy of the sources), silver (cleaned), gold (modelled for analysis and labels), features (per-card statistics) |
| DP1, DP2, DP3 | the course's three batch pipelines: sources to bronze, bronze to silver and gold, gold to features |
| Feast offline / online store | the same features kept twice: as they were at any past moment (to train), and the latest value per card (to score) |
| PSI | population stability index: how far a feature moved from the training data; above 0.25 counts as drift |
| MCP | Model Context Protocol: how an agent calls a tool server |
| A2A | agent-to-agent protocol: how one agent asks another |
| kind | the Kubernetes cluster inside the Docker VM; it holds Kubeflow Pipelines, KServe and all of Layer 3 |

## Overview

The overview shows the whole platform on one page: Layer 1 on top, Layer 2 bottom right, Layer 3 bottom left and the
shared services at the bottom. Codes in brackets below, such as (S1), name arrows of the system diagrams.

![Platform overview: Layer 1 on top, Layer 3 bottom left, Layer 2 bottom right](images/platform-overview.png)

A dashed frame holds a pipeline's steps, and a white step with pointed ends is a check. A box's colour says what kind
of part it is:

| Colour | Kind of part |
|---|---|
| grey | a system outside the platform (core banking, the authorization switch, the mobile app) |
| green | a pipeline or a job: it processes data |
| white | a service: it answers requests |
| blue | a store: data rests here |
| yellow | the event stream (Kafka) |
| purple | an entry point or gateway |
| dashed | a note for the reader |

Arrows run from sender to receiver, labelled with what moves. Their colours match the system diagrams: orange payment
scoring, blue streaming, green batch data, purple training and release (dashed for colour-blind readers), brown
monitoring, wine an agent question. A raspberry `NOVEL IDEA` pill marks the novel ideas.

### Layer 1: the data platform (top band)

The left column holds the sources: the core banking database (PostgreSQL), its nightly export, the authorization
switch and the mobile banking app, played here by `generator/load_source.py` and `generator/producer.py`. DP2 has one
pipeline per zone it writes, so the course's three batch pipelines are four:

| Pipeline | Reads | What it does | Writes |
|---|---|---|---|
| DP1, ingest to bronze | the six core banking tables (over JDBC), the export files, Flink's raw payment files | copies them unchanged, then checks them | `bronze` (`raw_*` tables) |
| DP2, silver pipeline | `bronze.raw_transactions`, `raw_customers`, `raw_ref_province_mapping` | removes duplicates, maps old province names to the 34 units | `silver.stg_transactions`, `silver.stg_customers` |
| DP2, gold pipeline | `silver.stg_*` and bronze's reference tables | dbt builds the star schema, Spark writes the fraud labels | `gold` (dims, `fact_transaction`, `label_transaction`) |
| DP3, feature pipeline | `gold.fact_transaction`, `bronze.raw_disputes` | per-card spending statistics over 30, 90 and 180 days | `gold.feat_card_txn_stats_daily`, the Feast offline store |

Every check task (`validate_*`) runs Great Expectations and stops the pipeline on a failure.

#### What starts each batch pipeline

No pipeline starts another. DP1, an Airflow DAG (directed acyclic graph of tasks), runs every night
([`pipelines/airflow/dags/dp1_source_to_bronze.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/dp1_source_to_bronze.py)).
Each pipeline ends with an Airflow dataset event for the zone it checked, and that event starts the pipeline that
reads the zone
([`pipelines/airflow/dags/common.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/common.py)).
The DP2 silver pipeline therefore depends on the bronze tables, not on DP1. It can also run by hand, even while DP1
writes, because a Delta reader always gets the last committed version ([airflow.md](data-platform/airflow.md)).

#### The nightly export goes through lakeFS

DP1 writes the export to `raw_transactions` on a lakeFS branch `dp1_<D>` (a Git-style branch of data files) and checks
it while readers still see `main`. DP1 merges the branch only when every check passes, so a bad export waits on its
branch ([novel_lakefs_wap.md](data-platform/novel_lakefs_wap.md)).

The DP2 and DP3 pipelines write first and check after, so a failed check stops only the dataset event, and with it the
next pipeline. A direct reader such as Trino can still see the unchecked rows until the next good run; lakeFS
branches for silver and gold would close that gap.

#### Trino and the Hive Metastore

Trino asks the Hive Metastore where each table lives and reads any zone's Delta files itself, so no pipeline arrow
leads to it.

#### Streaming

The four streaming jobs share one box because they run on one Flink cluster:

| Job | Flink API | What it does |
|---|---|---|
| Card features ([`pipelines/flink/rt_features.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/rt_features.py)) | DataStream API with keyed state | the card features of each payment |
| First device | DataStream API with keyed state | the first device of each card |
| Raw landing | Flink SQL through the Table API | writes the raw payments as JSON files into `landing/` for DP1 |
| Account takeover alerts (novel idea 1) | Flink SQL through the Table API | finds three patterns in the app events with `MATCH_RECOGNIZE`; runs on a replay so far |

Two always-on push jobs carry the features on: `push-online` into Redis for scoring and `push-offline` into Delta for
training.

### The hand-over: Feast

Feast is the hand-over between Layers 1 and 2, so training and serving see the same 20 features (`fraud_model_v1`,
[`ml/feature_repo/fraud_features.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/feature_repo/fraud_features.py)).

| Store | What it is | Written by | Read by |
|---|---|---|---|
| Offline | the `feat_*` Delta tables | DP3, `push-offline` | training, with point-in-time joins |
| Online | Redis | `push-online`, the materialize pipeline | the Scoring API, in milliseconds |

The materialize pipeline (Airflow DAG `feast_materialize`) starts on DP3's new features and copies each card's newest
daily row into Redis.

### Layer 2: the ML platform (right panel)

Serving is on the left, under the online store, and training on the right.

#### Serving

The authorization switch sends each payment to the Scoring API and waits for the decision (S1 to S5,
[`services/scoring_api/app/main.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/main.py)).
The Kafka topic `fraud_predictions` (S6) logs each payment, decision and fallback reason for the per-day drift report.

#### Live drift

Live drift follows the standard KServe detector pattern (M1 to M3). The Drift API returns the PSI of each feature
over the last 15 minutes against the training profile, without labels ([drift.md](ml-platform/drift.md)).

#### Training

The training pipeline
([`ml/pipelines/train_fraud_model.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/pipelines/train_fraud_model.py))
runs seven steps as pods; the overview draws six, because the check and the split share a box. Labels come from
`gold.label_transaction` and features from the Feast offline store. Each training set is a new Delta version, so every
model traces back to its exact rows.

Every trained model becomes an MLflow version. Only one better than production gets the alias `challenger`
([`ml/fraud_ml/registry.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/fraud_ml/registry.py))
and goes on to the [model release](#model-release). The first model was trained by hand in the notebook
([`ml/notebooks/fraud_model.ipynb`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/notebooks/fraud_model.ipynb))
with the same seven functions.

#### Retraining on drift

The drift pipeline
([`pipelines/airflow/dags/drift_monitoring.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/drift_monitoring.py))
scores the last 7 days daily with the production model and saves the report as an MLflow run. When a PSI is above
0.25 or the PR-AUC (area under the precision-recall curve) has fallen by more than 0.05, it starts a training run.
Its labels come from the simulation's ground truth. A real bank learns of fraud from disputes over about 60 days, so
only the PSI check would be immediate.

### Layer 3: the LLM and agent platform (left panel)

agentgateway is the wide purple bar across the panel because every call passes it. The support chat and the model
servers sit above it, and the agents and MCP tool servers below. The support chat adds its API key server side, so
the key never reaches the browser
([`agents/chart/templates/support-chat.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/support-chat.yaml)).
The gateway checks the key and passes the question to the coordinator, whose sub-tasks, tool calls and prompts pass
the gateway again (A1 to A10). A NetworkPolicy lets only the gateway and the kagent controller reach the coordinator.
The overview leaves out agentregistry, a catalog for people off the call path
([agents.md](llm-platform/agents.md#agent-registry)).

### What starts the pipelines, and the shared services

The Airflow box says what starts each pipeline ([batch pipelines](#what-starts-each-batch-pipeline)). The drift and
DataHub metadata pipelines run daily, and the RAG (retrieval-augmented generation) data pipeline runs when Jenkins or a
person starts it ([airflow.md](data-platform/airflow.md)).

The shared services row shows the tools every layer uses:

- the runtime: Docker Compose and kind
- observability, the data catalog, storage, secrets and the edge
- the Azure resources an IaC (infrastructure as code) run creates and destroys ([iac.md](operations/iac.md))
- CI/CD: Jenkins with its 11 pipelines, and GitHub Container Registry (the [CI/CD](#cicd) picture)

## System diagram, Layers 1 and 2

The boxes are the deployable units of Layers 1 and 2, and the arrows the data between them, numbered per flow.
`generator/producer.py` and `generator/load_source.py --part exports` play the three outside sources.

![System diagram, Layers 1 and 2: the flows S, R, B, T and M](images/platform-system-layers-1-2.png)

| Letter | Flow | Who / when | Path |
|---|---|---|---|
| S | Payment scoring | end user, every authorization | authorization switch -> Scoring API (features from Redis, score from KServe) -> decision, logged to Kafka |
| R | Streaming features | continuous | Kafka -> Flink -> Kafka -> push jobs -> Redis (online) and Delta (offline) |
| B | Batch data | daily, Airflow | Postgres + export files -> DP1 (bronze) -> DP2 silver -> DP2 gold -> DP3 (`feat_*`) -> materialize pipeline -> Redis |
| T | Training and deploy | ML engineer | lakehouse -> notebook / training pipeline -> MLflow -> model image -> KServe |
| M | Monitoring and retraining | live + daily | KServe payload logger -> Drift API (PSI); data drift pipeline (PR-AUC) -> training pipeline run |

| Rule | In the picture |
|---|---|
| Every box is a deployable unit | one compose service or Kubernetes workload; the tag top left says where. Feast is a library inside other units, so only its stores and registry have boxes |
| Arrows follow the data, the data on the arrow | Redis to the Scoring API (S2), because features flow to the API; a call without data (B2, M7) points from caller to callee |
| Numbered, one numbering per flow | five flows, each with its own colour, letter and 1..n |
| Few dashed lines, only off the main path | no dashed arrows; the dashed boxes are support services many units use (Hive Metastore, lakeFS, ml-db, DataHub) |

The five flow colours are at least 17 apart (distance in OKLab, a perceptual colour space, x 100), and the badge
letter carries the flow for colour-blind readers. Two crossings remain (M7 over T2, M2 over B8).

### Numbered arrows

| # | Flow | Data / call |
|---|---|---|
| S1 | Payment scoring | The bank's authorization switch, which receives each card payment from the card network, sends it to POST /v1/score (card, amount, channel, device); here ml/tools/replay_scoring.py plays the switch |
| S2 | Payment scoring | Feast reads the card's stored features from Redis (feature service fraud_model_v1) |
| S3 | Payment scoring | Feature vector to the model server (KServe V1 protocol, NodePort 31080, through the pod's agent sidecar) |
| S4 | Payment scoring | Probability of fraud from the production XGBoost booster |
| S5 | Payment scoring | Decision by the two thresholds; rule fallback when the model is late or down |
| S6 | Payment scoring | Every decision is logged to Kafka topic fraud_predictions, the record of decisions (a Kafka outage adds at most 50 ms, then the record is dropped; the decision never fails) |
| R1 | Streaming features | Every authorization (retries included) to Kafka topic card_authorizations (generator/producer.py replays the generated stream in arrival order) |
| R2 | Streaming features | The mobile banking app's events (login, password reset, new payee, transfer, biometric check) to Kafka topic app_events, replayed the same way; about 15 % arrive after the next event of their session |
| R3 | Streaming features | Flink reads card_authorizations (watermarks, dedup of network retries); ato_cep reads the app events (account takeover patterns -> ato_alerts_cep; so far on the replay topic app_events_replay) |
| R4 | Streaming features | Realtime features to card_features_rt, first (card, device) pairs to card_device_seen; ato_cep writes one alert per matched pattern to ato_alerts_cep |
| R5 | Streaming features | raw_landing writes the raw authorizations as JSON lines to the S3 landing zone; DP1 (ingest to bronze) loads them into bronze.raw_card_authorizations (Delta) |
| R6 | Streaming features | push-online reads card_features_rt and card_device_seen |
| R7 | Streaming features | Writes them to the Redis online store through Feast push (offsets committed after the write) |
| R8 | Streaming features | push-offline reads the same two topics |
| R9 | Streaming features | Appends them to gold.feat_card_auth_rt / gold.feat_card_device: the offline copy for training |
| B1 | Batch data | Core banking's nightly export job writes the day's settled transactions as Parquet files into s3://core-banking-export/transactions/, one export_date folder per day (here: generator/load_source.py --part exports) |
| B2 | Batch data | Airflow submits the Spark jobs of DP1, the two DP2 pipelines and DP3 (a call, no data); each pipeline checks what it wrote with Great Expectations, then announces the new version of its zone, which starts the next one |
| B3 | Batch data | DP1 copies the core banking tables over JDBC (customers, accounts, cards, merchants, disputes, province mapping) |
| B4 | Batch data | DP1 loads the new daily export folders from s3://core-banking-export |
| B5 | Batch data | DP1 writes bronze, the DP2 silver pipeline silver, the DP2 gold pipeline gold (dbt) and the labels, DP3 the feat_* tables, all Delta in s3://lakehouse; bronze.raw_transactions goes through lakeFS: a branch per DP1 run, merged into main after the checks |
| B6 | Batch data | Trino reads the Delta tables of any zone for analysts; the Hive Metastore tells it where each table lives (bronze.raw_transactions: catalog lakefs, branch main) |
| B7 | Batch data | The incremental materialize pipeline (DAG feast_materialize, on DP3's new features) reads feat_card_txn_stats_daily through the Feast offline store |
| B8 | Batch data | ... and loads the newest row per card into Redis (feast materialize-incremental) |
| T1 | Training and deploy | The notebook builds the training set: labels + Feast point-in-time features |
| T2 | Training and deploy | Metrics, plots and both models of the notebook run |
| T3 | Training and deploy | Steps 1 and 2 (load labels, build the training set) read the labels as of label_as_of and the point-in-time features |
| T4 | Training and deploy | Step 2 MERGEs the run's rows into ml/training_set_fraud_model_v1, one Delta version per run, so every model can be traced back to the exact rows it learned from |
| T5 | Training and deploy | Steps 5 to 7 (train, evaluate, register) log params, data versions, metrics and the model; every model is kept as a version, and gets alias challenger only when it passes the evaluation gate |
| T6 | Training and deploy | Jenkins pipeline fraud-predictor: on a new alias it builds the model into the predictor image (tagged with the model version and the commit), pushes it to ghcr.io, signs it and applies the InferenceService; a challenger waits for a person to approve the A/B test |
| M1 | Monitoring and retraining | KServe's payload logger (the agent sidecar, mode all) posts every request and its response as CloudEvents to the broker serving/default |
| M2 | Monitoring and retraining | Trigger drift-detector delivers them to POST /v1/inference-events: request events count the features, response events the score. Outlier and adversarial detectors would subscribe the same way |
| M3 | Monitoring and retraining | Bin counts per feature and minute in Redis db 1; GET /v1/drift returns the PSI vs the training profile |
| M4 | Monitoring and retraining | Data drift pipeline (DAG drift_monitoring, daily): the last 7 days of payments, their labels (the simulation's ground truth) and point-in-time features |
| M5 | Monitoring and retraining | Loads the production model to score them |
| M6 | Monitoring and retraining | Logs PR-AUC, recall and PSI as a run of experiment card_fraud_monitoring |
| M7 | Monitoring and retraining | On drift: a training pipeline run (train_fraud_model) through the Kubeflow Pipelines API, label_as_of = the DAG's day (a call, no data) |

## System diagram, Layer 3

The diagram is built around the gateway bar. Callers sit above it (the chat page and the three agents), callees
below it (the llm-d router and the three MCP servers), and the llama.cpp servers and stores under the cluster.

![System diagram, Layer 3: the flows A, K, C and O](images/platform-system-layer-3.png)

| Letter | Flow | Who / when | Path |
|---|---|---|---|
| A | Agent conversation | support staff, every question | NGINX -> support chat -> gateway -> coordinator -> gateway -> agents -> gateway -> MCP servers; LLM calls -> gateway -> llm-d -> llama.cpp |
| K | Knowledge ingest | RAG data pipeline `rag_ingest`, per release | bank documents (S3) -> chunks -> embeddings -> pgvector + Parquet -> DataHub checks |
| C | CI/CD | developer push | GitHub -> Jenkins -> signed image in GHCR (GitHub Container Registry) -> deploy -> gates -> live release; a failed gate rolls back |
| O | Observability and scaling | continuous | gateway + MCP metrics -> Prometheus -> Grafana and KEDA (agent replicas 2-4); agent spans -> Jaeger |

| Rule | In the picture |
|---|---|
| Every box is a deployable unit | a pod set in the kind cluster (tag = namespace), a compose service (tag = profile), a host process, or an internet service. Dotted frames group the three agents and the three MCP servers. Every call starts or ends at the gateway bar |
| Arrows follow the data, the data on the arrow | Redis to the card-data MCP server (A11) carries the card's features; a request's reply returns on the same call without a second arrow |
| Numbered, one numbering per flow | A, K, C and O; K, C and O reuse the colours of B, T and M, and A's wine is at least 16 apart (OKLab x 100) from every other flow |
| Few dashed lines | no dashed arrows; the dashed boxes are support units without a flow: Vault + External Secrets (every Secret of the platform), Agent Substrate (sandboxed agents from warm snapshots), agentregistry (the catalog), kagent (runs the agents; admin chat UI), Let's Encrypt and the Groq B side of the LLM A/B test, now at weight 0 |

No two arrows cross: the layout check in [`docs/diagrams/platform.py`](diagrams/platform.py) warns before drawing.

### Numbered arrows, Layer 3

| # | Flow | Data / call |
|---|---|---|
| A1 | Agent conversation | A question in the support chat (its own HTTPS host, with basic auth and a rate limit at NGINX) |
| A2 | Agent conversation | NGINX passes it to support-chat, which serves the chat page (one A2A message/send per question) |
| A3 | Agent conversation | support-chat forwards the question to the gateway route /a2a/coordinator and adds the support-app API key, so the key never reaches the browser. The gateway is the first hop of every question |
| A4 | Agent conversation | Route a2a-coordinator: the gateway checks the key (only support-app may call it), applies the rate limit and passes the question to the coordinator over A2A |
| A5 | Agent conversation | The coordinator's A2A calls to the two agents and its LLM calls, all through the gateway (kagent proxy.url) |
| A6 | Agent conversation | Route card-support-data-agents-internal: a sub-task for card-data-agent; only the coordinator's key may call it |
| A7 | Agent conversation | ... and for risk-agent (risk-agent-b, the B side of its model-config A/B test, sits behind the same route) |
| A8 | Agent conversation | card-data-agent's tool calls (MCP, its own API key) and LLM calls through the gateway |
| A9 | Agent conversation | risk-agent's tool calls and LLM calls through the gateway |
| A10 | Agent conversation | Routes /mcp/card-data, /mcp/fraud-score, /mcp/policy-rag: only the key of each server's agent sees its tools (300 calls/min per server) |
| A11 | Agent conversation | card-data-mcp, get_card_data: the card's online features from Redis through Feast (project card_fraud) |
| A12 | Agent conversation | card-data-mcp, get_policy_chunk: one policy chunk by id from pgvector (Feast project card_support_kb) |
| A13 | Agent conversation | policy-rag-mcp, search_policy: the question's vector from Qwen3-Embedding-0.6B |
| A14 | Agent conversation | fraud-score-mcp, score_payment: POST /v1/score with the payment the customer describes (merchant agent-what-if, direct HTTP, not through the gateway); the Scoring API answers with the score and decision |
| A15 | Agent conversation | Route /v1: the agent's API key is checked, request and token limits applied, personal data masked, then the InferencePool qwen3-8b |
| A16 | Agent conversation | The endpoint picker chooses a pod; its bridge forwards the prompt to llama.cpp on the host GPU |
| A17 | Agent conversation | policy-rag-mcp, search_policy: the chunks nearest to the question vector from pgvector, re-ranked by cosine |
| K1 | Knowledge ingest | rag_ingest reads the 5 bank documents from s3://bank-documents |
| K2 | Knowledge ingest | Steps chunk (57 chunks) and embed: one 1024-dim vector per chunk from the embedding server |
| K3 | Knowledge ingest | Step write: chunks + vectors into the Feast online store (pgvector) |
| K4 | Knowledge ingest | ... and their history into the offline store s3://lakehouse/kb/policy_chunks.parquet |
| K5 | Knowledge ingest | Step validate: 7 checks as assertions, plus lineage documents -> jobs -> feature view |
| C1 | CI/CD | Jenkins polls GitHub main for its 11 pipelines, one per deployable unit (docs/operations/cicd.md) |
| C2 | CI/CD | Agent pipelines fetch the prompt labelled production for each agent |
| C3 | CI/CD | MCP pipeline: tests (coverage gate 90 %), mutation test, image build, push to ghcr.io, cosign signature |
| C4 | CI/CD | helm upgrade --atomic of each MCP server; the node pulls the signed image from ghcr.io (Kyverno verifies it whenever it is installed) |
| C5 | CI/CD | Agent pipelines: helm upgrade --atomic of the agents, each Agent with its Langfuse prompt inline and the prompt version as an annotation |
| C6 | CI/CD | Eval gate: the eval dataset asked to risk-agent through the gateway; below 0.6 accuracy, helm rollback |
| C7 | CI/CD | Answers and their scores stored as a run of the Langfuse experiment |
| C8 | CI/CD | RAG pipeline: sets Variable rag_image to the new image, triggers rag_ingest (Airflow REST API) |
| O1 | Observability and scaling | Gateway metrics: requests per route and backend, LLM tokens, time to first token, PII (personal data) guardrail hits |
| O2 | Observability and scaling | MCP servers' metrics (one ServiceMonitor each): calls, failures and latency per tool |
| O3 | Observability and scaling | Grafana dashboards: Web API, compute, LLM telemetry, agent telemetry, A/B tests |
| O4 | Observability and scaling | KEDA's trigger: A2A requests per second for each agent |
| O5 | Observability and scaling | KEDA sets each agent's replicas between 2 and 4 |
| O6 | Observability and scaling | Agents send spans over OTLP (the OpenTelemetry protocol); the gateway's spans join the same traces (one conversation: about 20) |

## Deployment

The host row holds the CLIs, the llama.cpp servers and terraform. In the Docker Desktop VM, compose is on the left and
the kind node on the right; each box is one compose profile or namespace with its version and ports.

![Deployment: the host, the Docker Desktop VM (8 GB RAM), Azure and the SaaS](images/platform-deployment.png)

| Where | What runs there | Docs |
|---|---|---|
| The Windows PC (16 GB RAM, GTX 1070) | All of Layers 1-3: compose profiles for each phase, the kind cluster for Kubeflow Pipelines, KServe and Layer 3, and the two llama.cpp model servers next to the GPU | [getting_started.md](getting_started.md) |
| Azure (`rg-cardfraud-dev`, Poland Central) | Only during an IaC run: Terraform creates a VM, AKS (Azure Kubernetes Service) and a container registry, Ansible deploys the model server, and `terraform destroy` removes it all | [iac.md](operations/iac.md) |
| SaaS | GitHub, Langfuse Cloud EU (agent prompts, eval experiments), Groq (side B of the LLM A/B test), Let's Encrypt with DuckDNS (the HTTPS certificate) | [cicd.md](operations/cicd.md), [ab_testing.md](llm-platform/ab_testing.md), [edge_security.md](operations/edge_security.md) |

| Decision | Why |
|---|---|
| One Docker Desktop VM, eight compose profiles | each phase starts only what it needs, because the 8 GB VM cannot hold every profile at once |
| Kubernetes for Kubeflow Pipelines, KServe and all of Layer 3 | Kubeflow Pipelines and KServe need it, and the Layer 3 tools (agentgateway, llm-d, kagent, KEDA) are Kubernetes operators |
| Model servers on the host | the GTX 1070 (Pascal) cannot run vLLM, and the VM cannot see the GPU. llama.cpp serves chat on :8085 and embeddings on :8086; llm-d routes to thin bridge pods that forward to the host |
| kind node joined to `fraud_default` | pods reach the compose services by name (such as `kafka:19092`), and compose reaches the cluster through NodePorts (31080 KServe, 31888 Kubeflow Pipelines API) |
| NGINX Ingress on the node's ports 80/443 | the only way in from a browser: the UI hosts under `*.cvinhnguyen.duckdns.org`, with a wildcard certificate kept in Vault and basic auth on every UI except Grafana |
| GitHub Container Registry (`ghcr.io/cvinhnguyen`) | Jenkins pushes every image there with its version tag and cosign signature; the kind node and compose pull from it |
| Alias `lakehouse-s3` for SeaweedFS | Kubeflow Pipelines installs its own `seaweedfs` Service, which shadows the short name inside the cluster |
| Ports published on 127.0.0.1 only | nothing is reachable from the network; secrets stay in `infra/.env` (gitignored) or Vault |
| Azure only for the IaC run | the subscription's limits (6 vCPU, a GPU quota of 0, $100 of credit) keep the rest on the PC ([iac.md](operations/iac.md#why-not-all-of-it-on-azure)) |

## CI/CD

Jenkins runs 11 pipelines, one per deployable unit, so each unit releases and rolls back on its own
([cicd.md](operations/cicd.md)). The picture groups the pipelines by where they deploy: six to Docker Compose and five
to the kind cluster.

![CI/CD: what starts a release, Jenkins and its credentials, GHCR, then the 11 pipelines by where they deploy, each with its check and rollback](images/platform-cicd.png)

### The path every release shares

Jenkins polls GitHub main every 5 minutes and runs the pipelines whose files changed. A new production prompt in
Langfuse or a moved model alias in MLflow also starts a release. The pipeline tests the change, builds an image tagged
with its version, signs tool server and model images with cosign, and pushes the image to GitHub Container Registry
(ghcr.io). It deploys with the unit's own tool, such as Helm in kind or a recreated container in compose. A check
follows, the running unit shows its version, and the pipeline rolls back when the check fails.

### Model release

`fraud-predictor` starts when an MLflow alias moves. It tests that the model loads and scores, builds and signs the
image, and applies the InferenceService (`card-fraud` for production, `card-fraud-challenger` for challenger). A
challenger gets 10% of the cards only after a person approves the A/B test in Jenkins
([serving.md](ml-platform/serving.md#model-release-pipeline)). To promote or roll back a model, move the alias
`production` in MLflow.

### Agent release

`card-support-data-agents`, then `card-support-coordinator`, release the agents with each agent's Langfuse prompt
written inline, so `kubectl get agent` shows which prompt runs. For the data agents, the eval gate follows (a novel
idea): risk-agent answers 20 questions, and below 0.6 accuracy `helm rollback` restores the release
([novel_eval_gate.md](llm-platform/novel_eval_gate.md)).

### The other pipelines

The other pipelines follow the same pattern. The MCP servers' pipeline signs each image, and Kyverno, installed on kind
for the demo, starts a pod only if the signature is valid. This is the other novel idea
([novel_supply_chain.md](operations/novel_supply_chain.md)).

## Run it

One script,
[`docs/diagrams/platform.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/diagrams/platform.py),
draws all five pictures and prints the arrow tables from the same arrow list. It runs on the host with the Python
standard library, writes `docs/images/platform-*.svg`, and renders the PNGs next to them with headless Chrome or Edge.
After a change, paste the printed tables into this page again. Run it from the repo root:

```bash
python docs/diagrams/platform.py            # every view
python docs/diagrams/platform.py system-layer-3    # only the named views (overview, system-layers-1-2, system-layer-3, deployment, cicd)
```

It warns when an arrow crosses a box, a label overlaps one, or two Layer 3 arrows cross.
