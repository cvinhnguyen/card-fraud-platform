# Card Fraud Platform

Real-time card fraud detection and card support agents for a Vietnamese digital bank. Card payments and app events
feed a lakehouse and streaming features, a fraud model scores every authorization in milliseconds, and support agents
answer card questions from the same data. Built as the EDAI K11 coursework in three layers; all data is synthetic,
with real bank data problems injected at measured rates. The [architecture](docs/architecture.md) explains every
part.

![Platform overview: the sources on the left, Layer 1 on top, Layer 3 bottom left, Layer 2 bottom right, the shared services and the flow key at the bottom](docs/images/platform-overview.png)

## Table of contents

- [Layer 1: data platform](#layer-1-data-platform)
- [Layer 2: ML platform](#layer-2-ml-platform)
- [Layer 3: LLM and agent platform](#layer-3-llm-and-agent-platform)
- [Deployment and CI/CD](#deployment-and-cicd)
- [Repository structure](#repository-structure)
- [Documentation map](#documentation-map)
- [Getting started](#getting-started)

## Layer 1: data platform

- **Sources:** core banking (Postgres), the nightly transaction export, card authorizations and app events on Kafka,
  fraud labels that arrive weeks later. **~1 GB** by default with 2% duplicates, merchant skew, renamed provinces
  and late events. [Data](docs/data-platform/data_characteristics.md).
- **Batch:** Airflow runs DP1 (sources to bronze), DP2 (silver and gold, dbt-spark) and DP3 (features) on Spark and
  Delta; each announces its zone to the next pipeline only after Great Expectations passes. [Airflow](docs/data-platform/airflow.md) ·
  [Spark jobs](docs/data-platform/spark_jobs.md) · [dbt](docs/data-platform/dbt_gold.md).
- **Write-Audit-Publish (novel idea):** the export lands on a lakeFS branch and merges only when its checks pass. An
  export with **20 card numbers** stayed on its branch; `main` held **0**.
  [lakeFS WAP](docs/data-platform/novel_lakefs_wap.md).
- **Streaming:** Flink computes realtime card features and fixes late events (**483 dropped to 0**) and out-of-order
  app events (takeovers caught **70.1% to 100%**). [Flink jobs](docs/data-platform/flink_jobs.md).
- **Flink CEP (novel idea):** `MATCH_RECOGNIZE` finds three account takeover patterns in **~4 s on 300,000 events**,
  against 14 to 26 minutes hand-written; **791 of 791** `new_device` takeovers on a held-out window.
  [CEP](docs/data-platform/novel_flink_cep.md).
- **Performance:** Z-order cuts a card lookup from **14.8 s to 0.71 s**; at **100 GB** the sort-merge join runs out
  of memory and a broadcast join takes **48 min**. [100 GB](docs/performance/scale_100g.md) ·
  [Spark](docs/performance/spark_optimization.md) · [Storage](docs/performance/storage_optimization.md).
- **Governance:** DataHub holds every table, its lineage from OpenLineage and each day's check results.
  [DataHub](docs/data-platform/datahub.md).

![System diagram, Layers 1 and 2: deployable units and the numbered data flows between them](docs/images/platform-system-layers-1-2.png)

## Layer 2: ML platform

- **Feature store:** one Feast definition of **20 features**; Delta builds training sets, Redis serves them.
  [Feature store](docs/ml-platform/feature_store.md).
- **Training:** Kubeflow Pipelines trains a distributed XGBoost in seven steps and registers it in MLflow. In the
  2026-10-20 notebook run, test **PR-AUC 0.858** against 0.584 for logistic regression, **recall 0.914 at 1% FPR**.
  [Training](docs/ml-platform/ml_training.md).
- **Serving:** the Scoring API combines Feast features with a KServe score and falls back to rules when the model is
  down. Load test: **34.5 req/s, p95 50 ms, 0 failures**. [Serving](docs/ml-platform/serving.md) ·
  [Load test](docs/operations/testing.md#load-test-locust).
- **Drift:** the Drift API measures PSI live; a daily check saw **PR-AUC fall from 0.87 to 0.28** and started
  retraining. [Drift](docs/ml-platform/drift.md).

## Layer 3: LLM and agent platform

- **Agents:** a coordinator asks a card data agent and a risk agent, which call three MCP tool servers (card
  features, fraud score, policy search). [Agents](docs/llm-platform/agents.md).
- **Gateway and model:** agentgateway checks every caller's key, limits tokens and masks personal data; Qwen3-8B runs
  on llama.cpp on a GTX 1070, with speculative decoding **+46%** decode speed.
  [LLM platform](docs/llm-platform/llm_platform.md) · [Benchmark](docs/llm-platform/llm_benchmark.md).
- **RAG:** Airflow turns the bank's card documents into **57 chunks** with vectors in Feast.
  [RAG pipeline](docs/llm-platform/rag_pipeline.md) · [A/B testing](docs/llm-platform/ab_testing.md).
- **Eval gate (novel idea):** after each data agents release the risk agent answers **20 questions twice**, and the
  release rolls back below **0.6** mean accuracy; the gate rolled back build #20 (0.58) and build #37 (0.45). [Eval gate](docs/llm-platform/novel_eval_gate.md).

![System diagram, Layer 3: agents, gateway, model servers, RAG data pipeline, CI/CD and observability, numbered per flow](docs/images/platform-system-layer-3.png)

## Deployment and CI/CD

- **Platform:** one Windows PC (16 GB RAM, GTX 1070): Docker Compose profiles plus a kind cluster for Kubeflow,
  KServe and Layer 3. Terraform, Ansible and kubectl deploy the model server to Azure and destroy it after.
  [IaC](docs/operations/iac.md).
- **Delivery:** Jenkins runs **11 pipelines**, one per deployable unit; each deploys, checks the running unit and
  rolls back on failure. [CI/CD](docs/operations/cicd.md).
- **Signed images (novel idea):** CI signs every MCP server image, and Kyverno, installed for the demo, starts an MCP
  server pod only if the signature is valid.
  [Supply chain](docs/operations/novel_supply_chain.md).
- **Quality and operations:** **100%** test coverage on both APIs, **243 of 245** mutants killed on the MCP servers;
  HTTPS, logins and Vault secrets; Prometheus, VictoriaLogs and Jaeger. [Testing](docs/operations/testing.md) ·
  [Edge](docs/operations/edge_security.md) · [Observability](docs/operations/observability.md).

![Deployment: host tools and model servers, compose profiles in the Docker Desktop VM, the kind cluster's namespaces, Azure and the SaaS](docs/images/platform-deployment.png)

![CI/CD: what starts a release, Jenkins and its credentials, GHCR, then the 11 pipelines by where they deploy, each with its check and rollback](docs/images/platform-cicd.png)

## Repository structure

| Path | Contents |
|---|---|
| `generator/` | Synthetic source systems: data with injected problems, Kafka producer, checks, the card documents |
| `pipelines/` | Airflow DAGs, Spark jobs, dbt project, Flink jobs, the RAG pipeline's Jenkinsfile |
| `ml/` | Feast repos, the `fraud_ml` library, the Kubeflow pipeline, push and drift jobs, notebook |
| `services/` | Scoring API, Drift API, KServe predictor, the three MCP servers |
| `agents/` | Agent Helm chart, prompts, eval gate, agent registry catalog |
| `infra/` | Docker Compose, images, kind and Layer 3 scripts, Jenkins, Terraform, Ansible |
| `docs/` | Architecture, getting started and one folder per area; `diagrams/platform.py` draws the pictures |

## Documentation map

| Section | Pages |
|---|---|
| Overview | [Architecture](docs/architecture.md) · [Getting started](docs/getting_started.md) |
| Data (Layer 1) | [Data characteristics](docs/data-platform/data_characteristics.md) · [Schema design](docs/data-platform/schema_design.md) · [Airflow](docs/data-platform/airflow.md) · [Spark jobs](docs/data-platform/spark_jobs.md) · [dbt gold](docs/data-platform/dbt_gold.md) · [Flink jobs](docs/data-platform/flink_jobs.md) · [DataHub](docs/data-platform/datahub.md) · [OpenLineage](docs/data-platform/openlineage.md) · [Flink CEP](docs/data-platform/novel_flink_cep.md) · [lakeFS WAP](docs/data-platform/novel_lakefs_wap.md) |
| Performance | [Spark](docs/performance/spark_optimization.md) · [Storage](docs/performance/storage_optimization.md) · [Docker](docs/performance/docker_optimization.md) · [100 GB](docs/performance/scale_100g.md) |
| ML (Layer 2) | [Feature store](docs/ml-platform/feature_store.md) · [Training](docs/ml-platform/ml_training.md) · [Serving](docs/ml-platform/serving.md) · [Drift](docs/ml-platform/drift.md) |
| LLM (Layer 3) | [LLM platform](docs/llm-platform/llm_platform.md) · [Benchmark](docs/llm-platform/llm_benchmark.md) · [Agents](docs/llm-platform/agents.md) · [RAG](docs/llm-platform/rag_pipeline.md) · [A/B testing](docs/llm-platform/ab_testing.md) · [Eval gate](docs/llm-platform/novel_eval_gate.md) |
| Operations | [CI/CD](docs/operations/cicd.md) · [Signed images](docs/operations/novel_supply_chain.md) · [Testing](docs/operations/testing.md) · [Edge and secrets](docs/operations/edge_security.md) · [Observability](docs/operations/observability.md) · [IaC](docs/operations/iac.md) |

## Getting started

Needs Docker and Python 3. The 8 GB Docker VM cannot hold every profile at once, so each phase starts only its own.

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt
.venv/Scripts/python infra/make_env.py          # random local secrets (gitignored)
docker compose -f infra/docker-compose.yaml --profile core up -d
```

[docs/getting_started.md](docs/getting_started.md) brings up every layer step by step and lists the UIs.
