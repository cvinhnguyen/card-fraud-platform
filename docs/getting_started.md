# Getting started

These steps bring the whole platform up on one machine, from the generated source data to the agents. Run every
command from the repo root with Docker and Python 3; the [architecture](architecture.md) explains what each part does.

## Layers 1 and 2

These commands bring up Layers 1 and 2, from the source data to a training run. Before you start:

- The 8 GB Docker VM cannot hold every profile at once. Run `stream` alone, keep `trino` and `dbt` off while `orch` +
  `gov` run, and stop the kind cluster while Airflow and DataHub run.
- `generator/config.yaml` sets the data volume (~1 GB, about 7 min to generate; `check_data.py` needs ~4.3 GB RAM).
  For a smoke test, run `generate.py --scale 0.05`.
- The venv path is `.venv/Scripts` on Windows and `.venv/bin` on macOS or Linux.
- From Git Bash, prefix `docker compose exec` with `MSYS_NO_PATHCONV=1` so `/opt/...` paths are not rewritten.

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt
.venv/Scripts/python infra/make_env.py                        # once: random local secrets (gitignored)
docker compose -f infra/docker-compose.yaml --profile core up -d
.venv/Scripts/python infra/init_infra.py                      # buckets + Kafka topics
.venv/Scripts/python generator/generate.py                    # source data -> data/source
.venv/Scripts/python generator/check_data.py                  # assert every injected problem
.venv/Scripts/python generator/load_source.py                 # Postgres core_banking (127.0.0.1:5433) + s3://core-banking-export
.venv/Scripts/python generator/producer.py --speed 200        # replay card_authorizations into Kafka (--topic app_events, --replay-from, --limit)

# Batch stack: Spark + Hive Metastore + Trino, then the DP1 job and DP2's silver and labels jobs by hand
docker compose -f infra/docker-compose.yaml --profile core --profile batch up -d --build
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/ingest_bronze.py --txn-root s3a://lakehouse/bronze
.venv/Scripts/python infra/init_lakefs.py                     # the export table moves under lakeFS (zero-copy); later loads: DP1 branches
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_silver.py
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_labels.py
docker exec -it trino trino --execute "SELECT count(*) FROM lakefs.bronze.raw_transactions"

# Gold with dbt-spark through the Spark Thrift Server, then the DP3 features
docker compose -f infra/docker-compose.yaml --profile dbt up -d spark-thrift
.venv/Scripts/dbt build --project-dir pipelines/dbt --profiles-dir pipelines/dbt
docker compose -f infra/docker-compose.yaml exec spark-master /opt/spark/bin/spark-submit /opt/jobs/build_features.py   # DP3, reads gold

# Streaming: Flink session cluster (UI http://127.0.0.1:8088), each check replays a slice and verifies the job
docker compose -f infra/docker-compose.yaml --profile core --profile stream up -d --build
.venv/Scripts/python pipelines/flink/check_windows.py --replay-from "2026-06-01 00:00" --limit 20000

# Pipelines on Airflow: DP1 runs daily; DP2, DP3 and materialize run on the dataset events of the zones they read
# (unpause them first, see docs/data-platform/airflow.md); DataHub receives lineage and validation results
docker compose -f infra/docker-compose.yaml --profile core --profile batch --profile orch --profile gov up -d --build
docker exec airflow-scheduler airflow dags backfill dp1_source_to_bronze -s 2026-10-12 -e 2026-10-15   # DP2/DP3 follow on the events

# Layer 2: Feast, MLflow, notebook, APIs (profile ml); KFP + KServe on kind
docker build -t fraud/ml:0.1 infra/ml                              # dependencies image: Jenkins builds the code image on it
docker compose -f infra/docker-compose.yaml --profile core --profile ml up -d   # notebook, push jobs, APIs: images from GHCR (:latest)
docker compose -f infra/docker-compose.yaml exec notebook feast -c /opt/ml/feature_repo apply   # order + bootstrap: docs/ml-platform/feature_store.md
bash infra/k8s/up.sh && bash infra/k8s/platform.sh                 # kind cluster, KFP 2.17, KServe 0.21
pip install kfp==2.17.0 kfp-kubernetes==2.17.0                      # host venv: the KFP client
kubectl -n kubeflow port-forward svc/ml-pipeline 31888:8888 &      # the KFP API on 127.0.0.1:31888
python ml/pipelines/train_fraud_model.py --run --label-as-of 2026-10-15                # see docs/ml-platform/ml_training.md
```

## Layer 3

Start the model servers on the host first
([docs/llm-platform/llm_platform.md](llm-platform/llm_platform.md#start-the-model-servers)), then run these
idempotent scripts in order. The `rag_ingest` line needs Airflow (profile `orch`).

```bash
sh infra/k8s/vault.sh                  # Vault + External Secrets; secrets.sh writes every secret into Vault
sh infra/k8s/llm-platform.sh           # Gateway API, agentgateway, llm-d router, kagent, Agent Substrate, KEDA, agentregistry
sh infra/k8s/observability.sh          # Prometheus + Grafana (dashboards), VictoriaLogs, Jaeger
sh infra/k8s/edge.sh && sh infra/k8s/tls.sh   # NGINX Ingress + routes, then the HTTPS certificate (DuckDNS, Let's Encrypt)
.venv/Scripts/python generator/load_source.py --part documents && docker exec airflow-scheduler airflow dags trigger rag_ingest
sh infra/jenkins/setup.sh              # Jenkins (profile cicd): its 11 pipelines test, build and deploy every unit (docs/operations/cicd.md)
arctl apply -f agents/registry/catalog.yaml   # the registry catalog (kubectl -n agentregistry port-forward svc/agentregistry 12121:12121)
```

To deploy the MCP servers and agents without Jenkins:

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u "$GHCR_USER" --password-stdin
docker build --target runtime -t ghcr.io/cvinhnguyen/card-support-mcp:<tag> services/card_support_mcp
docker push ghcr.io/cvinhnguyen/card-support-mcp:<tag>
for s in card-data fraud-score policy-rag; do
  helm upgrade --install $s-mcp services/card_support_mcp/chart -f services/card_support_mcp/chart/values-$s.yaml -n card-support --atomic --set image.tag=<tag>
done
helm upgrade --install card-support-data-agents agents/chart -n kagent -f agents/chart/values-data-agents.yaml
helm upgrade --install card-support-coordinator agents/chart -n kagent -f agents/chart/values-coordinator.yaml
```

## UIs

Passwords are in `infra/.env`.

| UI | Address |
|---|---|
| Spark master | http://127.0.0.1:8080 |
| Spark, running job | http://127.0.0.1:4040 |
| Spark, finished jobs | http://127.0.0.1:18080 |
| Trino | http://127.0.0.1:8090 |
| lakeFS | http://127.0.0.1:8001 |
| Flink | http://127.0.0.1:8088 |
| Airflow | http://127.0.0.1:8082 (user `admin`) |
| DataHub | http://127.0.0.1:9002 (user `datahub`) |
| MLflow | http://127.0.0.1:5000 |
| Jupyter | http://127.0.0.1:8899 (token `JUPYTER_TOKEN`) |
| KFP (Kubeflow Pipelines) UI | http://127.0.0.1:31880 (port-forward, `infra/k8s/platform.sh`) |
| Scoring API | http://127.0.0.1:8000/docs |
| Drift API | http://127.0.0.1:8002/docs |
| Jenkins | http://127.0.0.1:8095 (user `admin`) |
| Layer 3, behind NGINX | https://support, agents, registry, grafana, logs, traces and api `.cvinhnguyen.duckdns.org` (user `admin`, `EDGE_ADMIN_PASSWORD`; Grafana has its own login) |
