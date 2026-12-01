# CI/CD with Jenkins

**Status:** done with limits; Jenkins runs in compose on the PC (profile `cicd`); last measured in the CI run of
2026-11-30 (agent pipelines: 2026-11-21).

Jenkins (CI/CD: continuous integration and delivery) tests every change to a service, model, agent prompt or data
pipeline and ships it the same way every time. It runs 11 pipelines, one Jenkinsfile per deployable unit, next to the
code it ships. Each ends with a check against the running platform, and a failed check puts back the version that ran
before; since 2026-11-12 the agent pipelines' failure handler has rolled back four releases
([Data agents](#data-agents)). On 2026-11-30, 9 of the 11 pipelines ran again on `main`; the two agent pipelines need
Docker stopped ([CI run of 2026-11-30](#ci-run-of-2026-11-30)).

Code: [`infra/jenkins/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/jenkins) ·
[`infra/jenkins/casc.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/casc.yaml) ·
the Jenkinsfiles in [Pipelines](#pipelines)

![Jenkins full stage view of card-support-mcp: #16 passed every stage, from the unit tests and the mutation test to the signature, the deploy of the three servers and the smoke test; #15 was a poll with nothing to build](../images/cicd_card-support-mcp.png)

## Pipelines

The 11 pipelines cover the three layers. Layer 1 has the batch pipelines (Airflow DAGs, Spark jobs, dbt), the Flink
jobs and the two push jobs that feed the feature store. Layer 2 has the training pipeline, the model server (KServe),
the Scoring API and the Drift API. Layer 3 has the RAG (retrieval-augmented generation) data pipeline, the three MCP
(Model Context Protocol) tool servers, the two data agents and the coordinator. In the
[architecture](../architecture.md#system-diagram-layer-3) pictures, Jenkins is the CI/CD row of the overview and the
C flow of Layer 3.

Jenkins polls GitHub `main` every 5 minutes and runs a pipeline only when its own paths changed. Every 15 minutes it
also checks the model aliases in MLflow for the model server pipeline and the production prompts in Langfuse for the
agent pipelines ([Agents](#agents)).

| Jenkins job | Jenkinsfile | Runs when | Rubric |
|---|---|---|---|
| `rag-pipeline` | [`pipelines/rag/Jenkinsfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/rag/Jenkinsfile) | RAG steps, DAG, documents or ml image changed | C33 |
| `card-support-mcp` | [`services/card_support_mcp/Jenkinsfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile) | `services/card_support_mcp/**` changed | B34 |
| `card-support-data-agents` | [`agents/Jenkinsfile.data-agents`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents) | `agents/**` changed, after the MCP pipeline, or a new production prompt | C34 |
| `card-support-coordinator` | [`agents/Jenkinsfile.coordinator`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.coordinator) | `agents/**` changed, after the data agents, or a new production prompt | C35 |
| `stream-feature-jobs` | [`ml/jobs/Jenkinsfile.stream`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/Jenkinsfile.stream) | push jobs, ML library, Feast repo or ml image changed | B36 |
| `fraud-predictor` | `services/predictor/Jenkinsfile` | an MLflow alias moved (checked every 15 min), `services/predictor/**` or the KServe manifests changed | |
| `fraud-scoring-api` | `services/scoring_api/Jenkinsfile` | `services/scoring_api/**` changed | |
| `fraud-drift-api` | `services/drift_api/Jenkinsfile` | `services/drift_api/**` changed | |
| `batch-pipelines` | `pipelines/airflow/Jenkinsfile` | the DAGs, Spark jobs, dbt or their ml code changed | |
| `training-pipeline` | `ml/pipelines/Jenkinsfile` | the training pipeline, ML library, Feast repo or ml image changed | |
| `flink-jobs` | `pipelines/flink/Jenkinsfile` | `pipelines/flink/**` changed | |

Each pipeline runs its unit tests ([testing.md](testing.md)), then builds, tags and pushes its image to GHCR (GitHub
Container Registry, `ghcr.io/cvinhnguyen`). The tool server, data agent and coordinator pipelines form a chain, each
starting the next when it succeeds.

| Jenkins job | Before deploy | Ships and deploys | After deploy | A bad release |
|---|---|---|---|---|
| `rag-pipeline` | unit tests, DAG check | image `fraud-ml-train:rag-<commit>`, released as the Airflow Variable `rag_image`, then a run of the DAG `rag_ingest` | reads the run's validation results | `rag_image` goes back to the previous image; bad chunks stay in the store until the next run |
| `card-support-mcp` | unit tests with a 90% coverage gate, mutation test, cosign signature | one `helm upgrade --atomic` per server in `card-support` | smoke test of each server | `--atomic` rolls back a server that never gets Ready; after a later failure, `helm rollback` runs on every server already upgraded |
| `card-support-data-agents` | prompts from Langfuse, `helm upgrade --dry-run=server` | `helm upgrade --atomic` in `kagent`, then `agents/wait_ready.sh` | A2A (agent-to-agent protocol) smoke test, then the eval gate | `helm rollback` ([novel_eval_gate.md](../llm-platform/novel_eval_gate.md)) |
| `card-support-coordinator` | as the data agents | Helm release in `kagent` | A2A smoke test | as the data agents |
| `stream-feature-jobs` | unit tests | image `fraud-ml-train:push-<commit>`; recreates `push-online` and `push-offline` | one marked message must reach Redis and Delta | both containers go back to their previous image |
| `fraud-predictor` | MLflow aliases compared with what runs, model fetched, release check in the image, cosign signature | `fraud-predictor:v<model version>-<commit>`; `kubectl apply` of `card-fraud` and `card-fraud-challenger`; the A/B split after a person approves | a predict call must answer with the released version | each InferenceService gets back its previous image and version ([serving.md](../ml-platform/serving.md#model-release-pipeline)) |
| `fraud-scoring-api` | unit tests with a 90% coverage gate, mutation test | `fraud-scoring-api:<commit>`; recreates `scoring-api` | `/readyz`, then one `POST /v1/score` scored by the model | previous image |
| `fraud-drift-api` | as the Scoring API | `fraud-drift-api:<commit>`; recreates `drift-api` | `/readyz`, then `/v1/drift` reports a model version | previous image |
| `batch-pipelines` | lint, unit tests, DAG imports, `dbt parse` | the commit's DAGs, Spark jobs and dbt in `/opt/release/<commit>`; the link `/opt/release/current` moves to them | a check-only silver run of DP2 (the batch pipeline from bronze to silver and gold) | the link moves back, the silver tables are restored and the check run is deleted |
| `training-pipeline` | unit tests | `fraud-ml-train:<commit>` and a Kubeflow pipeline version pinned to it; then the Variable `train_release` | every step of the new version runs that image | the Variable moves last, so a failed build changes nothing |
| `flink-jobs` | lint, imports in the Flink image | the always-on jobs `rt_features`, `device_seen` and `raw_landing`, each stopped with a savepoint and resubmitted from it | the new job restores the savepoint and completes a checkpoint within 3 minutes | the previous code is resubmitted from the same savepoint, so no state is lost |

The batch, Flink and training releases are also described on their own pages:
[airflow.md](../data-platform/airflow.md#releases-cicd), [flink_jobs.md](../data-platform/flink_jobs.md#releases-cicd)
and [ml_training.md](../ml-platform/ml_training.md#releases-cicd).

### What is live

| Unit | Where the version is |
|---|---|
| images | the tag is the commit (`v<model version>-<commit>` for the model server, `push-<commit>` and `rag-<commit>` for the ml image of the push jobs and RAG), and the label `org.opencontainers.image.revision` |
| InferenceServices | the annotation `fraud.platform/model-version` |
| Agents | the annotation `card-support/prompt`, with the Langfuse prompt and its version |
| batch pipelines | the Airflow Variable `batch_release` and the tag `release:<commit>` on every DAG |
| training pipeline | the Airflow Variable `train_release` |
| RAG pipeline | the Airflow Variable `rag_image` |
| Flink jobs | the commit is in the job's name |

Three pipelines build the ml image `fraud-ml-train`, each under its own tag, so a tag never names a build that its
pipeline did not test. Compose pulls every release from GHCR (`--pull always`), and a green release of
`scoring-api`, `drift-api` or the push jobs moves the tag `latest` to it. `latest` is the compose default, so a
`docker compose up` by hand keeps the release. To see what is live:

```bash
docker inspect scoring-api drift-api push-online push-offline --format '{{.Name}} {{.Config.Image}} {{index .Config.Labels "org.opencontainers.image.revision"}}'
kubectl -n serving get isvc -o custom-columns='NAME:.metadata.name,MODEL:.metadata.annotations.fraud\.platform/model-version,IMAGE:.spec.predictor.containers[0].image'
helm list -n card-support    # the MCP servers: the chart's image.tag is the commit
kubectl -n kagent get agents -o custom-columns='NAME:.metadata.name,PROMPT:.metadata.annotations.card-support/prompt'
docker exec flink-jobmanager flink list    # the live Flink jobs: <job> <commit>
```

## Jenkins setup

Jenkins 2.580.1 runs as the compose service `jenkins` (profile `cicd`, UI on `127.0.0.1:8095`)
([`infra/docker-compose.yaml`
L789-L810](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L789-L810)).
Its image
([`infra/jenkins/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/Dockerfile))
adds the Docker CLI, kubectl, Helm, cosign and the plugins in
[`infra/jenkins/plugins.txt`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/plugins.txt).
[`infra/jenkins/casc.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/casc.yaml)
(Jenkins Configuration as Code, JCasC) creates the admin user, the credentials and the jobs. The jobs poll because no
webhook reaches this machine, and one executor runs one pipeline at a time to fit in RAM.

Every Jenkinsfile skips its stages when nothing changed under its paths
([`pipelines/rag/Jenkinsfile`
L23-L30](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/rag/Jenkinsfile#L23-L30)).

### Credentials

Secrets start in the gitignored `infra/.env`, reach the container as Docker secrets, and JCasC turns each into a
Jenkins credential
([`infra/jenkins/casc.yaml`
L13-L30](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/casc.yaml#L13-L30)).
Jenkins masks the values in the log, and scripts pass them on stdin or through the environment, never as arguments.

| Credential id | Used by |
|---|---|
| `kubeconfig` | every deploy (ServiceAccount `ci/jenkins-deployer`) |
| `langfuse-public-key`, `langfuse-secret-key` | agent pipelines: system prompts and the eval experiment |
| `a2a-key-coordinator`, `a2a-key-support-app` | A2A smoke tests through agentgateway |
| `edge-admin-password` | MCP smoke test of the Web API through NGINX |
| `cosign-key`, `cosign-password` | signing our images |
| `ghcr` | GitHub user and a PAT with `write:packages`, for pushes |
| `ghcr-pull` | GitHub user and a PAT with only `read:packages`; becomes the pull Secret `ghcr-pull` in `serving` |
| `ml-db-password`, `redis-password`, `s3-access-key`, `s3-secret-key` | stream jobs and the two APIs |
| `airflow-admin` | RAG pipeline: release and run through the Airflow REST API |

![Jenkins global credentials: kubeconfig, Langfuse keys, A2A keys, edge password, database, Redis and S3 secrets, cosign key and password, Airflow login, and the GHCR logins ghcr (push) and ghcr-pull (pull only)](../images/cicd_jenkins_credentials.png)

### Access to the cluster and Docker

Jenkins deploys with its own ServiceAccount
([`infra/jenkins/rbac.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/rbac.yaml)),
whose kubeconfig
[`infra/jenkins/setup.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/setup.sh)
writes. Its role is bound only in `card-support`, `kagent` and `agentgateway-system`, where the charts write. In
`serving` a narrower Role allows InferenceServices and the drift feed's Broker and Trigger; it can create Secrets but
read or change only `ghcr-pull`. Jenkins therefore cannot touch
Vault, the monitoring stack or kube-system, although the role does not limit what a Jenkinsfile can run
([Limits](#limits)).

Jenkins uses the host's Docker socket to build images. Airflow only runs the RAG image, so it reaches Docker through
`docker-proxy`, which allows container and image calls and denies exec, build and volumes
([`infra/docker-compose.yaml`
L473-L491](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L473-L491)).
The DAG accepts as `rag_image` only a release in GHCR
([`pipelines/airflow/dags/rag_ingest.py`
L43-L48](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/rag_ingest.py#L43-L48)).

## RAG data pipeline

[`pipelines/rag/Jenkinsfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/rag/Jenkinsfile)
tests the steps of the DAG `rag_ingest`: chunk the bank documents, embed, write to the Feast knowledge base and
validate. Each step runs the image in the Variable `rag_image`, so a release is one Variable update
([rag_pipeline.md](../llm-platform/rag_pipeline.md)).

| Stage | What it does |
|---|---|
| Unit tests | builds the `test` stage of [`ml/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/Dockerfile) and runs [`ml/jobs/tests/test_rag_ingest.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/tests/test_rag_ingest.py) |
| DAG check | imports [`pipelines/airflow/dags/rag_ingest.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/rag_ingest.py) in the Airflow image and asserts its 5 tasks |
| Build + push image | `ghcr.io/cvinhnguyen/fraud-ml-train:rag-<commit>` |
| Release + run | sets `rag_image` through the Airflow REST API, triggers a run and waits for it ([`pipelines/rag/Jenkinsfile` L62-L96](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/rag/Jenkinsfile#L62-L96)) |
| Validation results | prints the checks the `validate_rag.run_checks` task logged |

Build #2 (2026-10-20) passed 6 unit tests, released the image and ran the DAG. Every check passed: 57 chunks, all
identical in the online store:

```text
ok   expect_table_row_count_to_be_between         observed=57
ok   expect_column_values_to_be_unique            observed=0
ok   expect_column_values_to_not_be_null          observed=0
ok   expect_column_value_lengths_to_be_between    observed=0
ok   expect_embedding_dimension_to_equal          observed=[1024]
ok   expect_every_document_to_have_chunks         observed=['authentication_rules', 'card_terms', 'dispute_policy', 'faq', 'fee_schedule']
ok   expect_online_store_to_match_offline         observed=57/57 chunks identical online
```

![Jenkins stage view of rag-pipeline: build #2 ran every stage, later polls stopped after checkout](../images/cicd_rag-pipeline.png)

## MCP servers

[`services/card_support_mcp/Jenkinsfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile)
ships the three MCP servers that the data agents use: card-data, fraud-score and policy-rag
([agents.md](../llm-platform/agents.md#the-three-mcp-servers)). It tests and signs one image and deploys it as one
Helm release per server.

| Stage | What it does |
|---|---|
| Unit tests + coverage gate | pytest in the `test` stage; fails under 90% coverage ([testing.md](testing.md#layer-3-the-card-support-mcp-servers)) |
| Mutation test | mutmut on the tool rules; fails under 80% of mutants killed |
| Build + push image | `ghcr.io/cvinhnguyen/card-support-mcp:<commit>` |
| Sign image (cosign) | signs the image by digest ([novel_supply_chain.md](novel_supply_chain.md)) |
| Deploy (helm --atomic) | one `helm upgrade --install --atomic` per server, with no unavailable pod during the update |
| Smoke test | the Web API must return a real card over HTTPS, and the three kagent RemoteMCPServers must accept the releases |
| post: success | starts `card-support-data-agents` |
| post: failure | `helm rollback` of every server already upgraded |

The coverage threshold sits in
[`services/card_support_mcp/pytest.ini`
L4](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/pytest.ini#L4), and
the two test stages in
[`services/card_support_mcp/Jenkinsfile`
L32-L50](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile#L32-L50).

### Builds of the MCP pipeline

| Build | Result |
|---|---|
| #9 | failed at "Sign image" ([Gotchas](#gotchas)) |
| #10 | passed: 97 tests at 97.84% coverage, 243 of 245 mutants killed, image `a1d4e12` signed, then started the data agents |
| #11 | passed after the trigger fix ([Gotchas](#gotchas)) and started data agents #29 |
| #13 | 2026-10-24, commit `7da43e5` that split the server into three: 118 tests at 98.31%, the three servers upgraded in 83 s, then data agents #35 ran the eval gate |
| #16 | same commit, passed every stage, then data agents #37 (eval failed, rolled back) and #40 (passed; [novel_eval_gate.md](../llm-platform/novel_eval_gate.md#proof)) |

Build #16 is the run in the stage view at the top of this page. Later builds are in
[CI test run of 2026-11-21](#ci-test-run-of-2026-11-21) and [CI run of 2026-11-30](#ci-run-of-2026-11-30).

## Agents

The agents' system prompts live in Langfuse (prompt `card-support/<agent>`, label `production`).
[`agents/fetch_prompts.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/fetch_prompts.sh)
pulls each into the Helm chart, which writes the prompt version into an annotation on each Agent. Both agent
pipelines compare the deployed versions with production
([`agents/Jenkinsfile.data-agents`
L23-L38](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L23-L38)),
so promoting a prompt in Langfuse redeploys the agent without a commit ([agents.md](../llm-platform/agents.md)).

### Data agents

[`agents/Jenkinsfile.data-agents`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents)
deploys card-data-agent and risk-agent (Helm release `card-support-data-agents`).

| Stage | What it does |
|---|---|
| Prompts from Langfuse | compares the production prompt versions with the deployed ones |
| Changed? | also deploys on a change under `agents/` or a manual or upstream start |
| Validate | rolls back a release left `pending-*`, then `helm lint` and a server-side dry run |
| Deploy | `helm upgrade --atomic`, then `agents/wait_ready.sh` waits until both Agents are Ready |
| Smoke test (A2A through the gateway) | one question per agent through agentgateway; the fee answer must cite `fee_schedule` or state the 2.5% fee |
| Eval gate (Langfuse experiment) | the risk agent answers the eval dataset; below 0.6 accuracy the build fails and the release is rolled back ([novel_eval_gate.md](../llm-platform/novel_eval_gate.md)) |

The eval gate stage and the failure handler are in
[`agents/Jenkinsfile.data-agents`
L92-L132](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L92-L132).
The failure handler:

```groovy
post {
  success {
    script { if (env.DEPLOY == 'true') { build job: 'card-support-coordinator', wait: false } }
  }
  unsuccessful {   // failed or aborted: an abort after the deploy rolls back too
    // a release that is live but failed its readiness wait, smoke test or eval gate goes back to the previous revision
    script {
      if (env.DEPLOYED == 'true') {
        withCredentials([file(credentialsId: 'kubeconfig', variable: 'KUBECONFIG')]) {
          sh 'helm rollback $RELEASE -n kagent --wait --timeout 5m'
        }
        echo "$RELEASE rolled back to its previous revision"
      }
    }
  }
}
```

Since 2026-11-12 the failure handler of the two agent pipelines has rolled back four releases, each ending with
`Rollback was a success`. The builds below ran an earlier Jenkinsfile, whose gate asked 12 questions once; it now asks
20 questions twice.

| Build | Started by | Result |
|---|---|---|
| #20 | a commit under `agents/` | eval 0.583 against the 0.6 gate: rolled back |
| #23 | risk-agent prompt v2 promoted in Langfuse | deployed v2; eval 0.917, pass |
| #27 | | Jenkins restarted during the eval, which counted as a failure and rolled back |
| #29 | MCP #11 | eval 0.95 and 0.90, pass; started the coordinator |
| #32 | the commit that split the MCP server into three | eval 0.90 and 0.95, pass |
| #35 | MCP #13 | eval 1.00 and 0.95, pass |
| #37 | MCP #16 | eval 0.20 and 0.70, rolled back: both fraud-score pods were briefly not Ready ([agents.md](../llm-platform/agents.md#gotchas)) |
| #39 | | stopped by a crash of the PC |
| #40 | by hand | eval 0.90 and 0.95, pass |
| #45 | the commit `e148f37` | eval 0.95 and 0.95, pass |

![Jenkins stage view of card-support-data-agents: #35 and #40 deployed the agents on the three MCP servers and passed the eval gate, #37 failed it and rolled back, #39 was aborted by a crash of the PC; the other rows are timer runs with nothing to deploy](../images/cicd_card-support-data-agents.png)

### Coordinator

[`agents/Jenkinsfile.coordinator`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.coordinator)
deploys the coordinator (Helm release `card-support-coordinator`) with the same first four stages as the data
agents. Its smoke test
([`agents/Jenkinsfile.coordinator`
L64-L84](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.coordinator#L64-L84))
calls the public A2A route `/a2a/coordinator` the way a client does, with a question that needs card data and policy.
The answer must state the fee from the policy, either by its citation or by the fee itself
([L78-L80](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.coordinator#L78-L80)):

```sh
            printf '%s' "$out" | jq -e '.result.status.state == "completed"' >/dev/null
            # the fee came from the policy search: its citation (written fee_schedule#2 or "fee schedule") or the fact itself
            printf '%s' "$answer" | grep -q -i -E 'fee[_ ]schedule|2[.,]5 ?%'
```

Build #24 (commit under `agents/`) answered: `coordinator: completed | The card made 3 payments in the last 30 days.
The foreign transaction fee is 2.5% for debit cards and 3.0% for credit cards (fee_schedule#2).`

![Jenkins stage view of card-support-coordinator: #39 (commit e148f37) and #40 (started by data agents #45) deployed and passed the client smoke test; #34 is red in the build list; the other rows are timer runs with nothing to deploy](../images/cicd_card-support-coordinator.png)

## Stream feature jobs

[`ml/jobs/Jenkinsfile.stream`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/Jenkinsfile.stream)
ships the two push jobs that write streaming features to the feature store: `push-online` (Kafka to Redis) and
`push-offline` (Kafka to Delta).

| Stage | What it does |
|---|---|
| Unit tests | the `test` stage of [`ml/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/Dockerfile): the push jobs, the RAG steps and the model registry ([`ml/jobs/tests/test_registry.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/tests/test_registry.py)) |
| Build + push image | `ghcr.io/cvinhnguyen/fraud-ml-train:push-<commit>` |
| Deploy | recreates `push-online` and `push-offline` on the new tag; a failed smoke test puts the previous image back |
| Smoke test | [`ml/tools/stream_smoke.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/tools/stream_smoke.py) sends one marked test message to Kafka; it must reach the online store and the offline table within 180 s ([`ml/jobs/Jenkinsfile.stream` L72-L82](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/Jenkinsfile.stream#L72-L82)) |

Build #2 passed 15 tests, and the smoke message arrived in 12.4 s online and 8.4 s offline.

![Jenkins stage view of stream-feature-jobs: build #2 ran every stage, later polls stopped after checkout](../images/cicd_stream-feature-jobs.png)

## CI run of 2026-11-30

After merge `df6507a` made compose pull releases only from GHCR, every pipeline but the two agent pipelines ran on
`main`.
Merge `0fadd1d` then gave each build of the ml image its own tag, and the four affected pipelines ran again:

| Pipeline | Build | Commit | What it showed |
|---|---|---|---|
| `fraud-scoring-api` | #5 | `df6507a` | 115 tests, 165 of 179 mutants killed; pulled from GHCR; smoke payment scored by model v1 |
| `fraud-drift-api` | #5 | `df6507a` | 57 tests, 99 of 99 mutants killed; reported model v1 |
| `stream-feature-jobs` | #23 | `df6507a` | 19 tests; smoke message online in 3.0 s, offline in 25.3 s |
| `fraud-predictor` | #22 | `df6507a` | `fraud-predictor:v1-df6507a` signed and Ready, answered with model v1 |
| `flink-jobs` | #10 | `df6507a` | the three live jobs resubmitted from a savepoint, state restored |
| `batch-pipelines` | #7 | `df6507a` | check-only DP2 silver run passed |
| `training-pipeline` | #3 | `df6507a` | 4 tests; every pipeline step on the new image |
| `card-support-mcp` | #24 | `df6507a` | 120 tests, 250 of 252 mutants killed; all three RemoteMCPServers accepted |
| `rag-pipeline` | #17 | `df6507a` | 57 of 57 chunks identical online and offline |
| `stream-feature-jobs` | #24 | `0fadd1d` | image `push-0fadd1d`; smoke message online in 7.1 s, offline in 27.3 s |
| `rag-pipeline` | #18 | `0fadd1d` | image `rag-0fadd1d`; 57 of 57 chunks identical |
| `batch-pipelines` | #8 | `0fadd1d` | check-only DP2 silver run passed |
| `training-pipeline` | #5 | `0fadd1d` | pushed only `:0fadd1d`; `latest` left as it was |

The agent pipelines did not run, because their chat model uses llama.cpp, which works on this PC only with Docker
stopped.

The bugs this run found:

| Pipeline | Bug | Fix |
|---|---|---|
| `training-pipeline` | moved `latest` before its checks, so the push jobs' default became an untested build | `45eebdd`: only the push jobs move `latest` |
| `training-pipeline`, `stream-feature-jobs`, `rag-pipeline` | all pushed the ml image as `:<commit>`, so the last run replaced the build the others had tested | `35524eb`: the tags `<commit>`, `push-<commit>` and `rag-<commit>` |

## CI test run of 2026-11-21

Every pipeline ran in Jenkins on 2026-11-21, except RAG (2026-10-20) and the agents' smoke test and eval gate
(2026-10-24), and the runs found the 13 bugs below. The [CI run of 2026-11-30](#ci-run-of-2026-11-30) repeats the
green builds; these rows show what it does not:

| Pipeline | Build | Result | What it showed |
|---|---|---|---|
| `flink-jobs` | #1 | failed | `OutOfMemoryError: Direct buffer memory` in the TaskManager (bug below) |
| `fraud-predictor` | #1 | green | v1 and v3 pushed and signed; `card-fraud` runs v1, `card-fraud-challenger` v3; then the A/B test below |
| `card-support-mcp` | #20 | failed | a disabled downstream job failed the post step; the rollback stopped at the first server (bug below) |
| `card-support-data-agents`, `card-support-coordinator` | #40, #40 | green | see [Agents](#agents); rollback and abort handling tested on 2026-11-21 |

In `fraud-predictor` #1, admin approved the A/B test (`AB_PERCENT=10`). Of 200 test payments, v1 scored 176, v3
scored 23 and the amount rule scored 1. On a second payment, 0 of 30 cards changed arm.

The bugs this run found:

| Pipeline | Bug | Fix |
|---|---|---|
| `flink-jobs` | TaskManager out of direct memory with three live jobs | `c92f0a5`: more off-heap memory |
| `batch-pipelines` | a failed check run held back later runs through `depends_on_past` | `c92f0a5`: the failure handler deletes the check run |
| `batch-pipelines` | `build_labels.py` failed when the MERGE changed nothing | `617f897`: the counts default to 0 |
| `batch-pipelines` | the check run started a gold run on old data | `1e05e5c`: conf `check_only` skips the publish |
| `fraud-predictor` | MLflow 3.16 answers a missing alias with HTTP 400, taken as an error | `76eb802`: it counts as no alias |
| `fraud-predictor` | the A/B steps recreated a stopped `scoring-api` | `d5c46da`: act only on a running `scoring-api` |
| `card-support-mcp` | the rollback stopped at the first failed server | `c935dd1`: every server is tried |
| agent pipelines | Validate kept an old field that kagent rejects next to the new one | `f0341fe`: `helm upgrade --dry-run=server` |
| agent pipelines | the readiness wait never ended after a spec change that left the pod as it was | `e4bc9e3`: `agents/wait_ready.sh` |
| every pipeline with a rollback | an aborted build skipped the rollback | `87706aa`: the rollback runs on failure and on abort |
| agent pipelines, `card-support-mcp` | an abort during `helm rollback` left the release `pending-rollback`, and later upgrades failed | `c72b6e6`: a `pending-*` release is rolled back before the upgrade |
| every pipeline with a rollback | Jenkins cut an aborted build's rollback off after 15 s | `54d21ed`: 15 minutes for an aborted build (`termGracePeriod=900s`) |
| compose services | a `docker compose up` by hand put the old local build back | `1fbccdd`: a green release becomes the compose default image |

## Run it

Start the kind cluster first (`infra/k8s/up.sh`), then:

```bash
sh infra/jenkins/setup.sh     # deploy ServiceAccount + its kubeconfig, then the Jenkins container (profile cicd)
```

Do these steps once, before the first push:

1. Put `GHCR_USER` and two classic personal access tokens in `infra/.env`. `GHCR_TOKEN` has `write:packages` and
   only Jenkins uses it. `GHCR_PULL_TOKEN` has only `read:packages` and becomes the model server's pull Secret, so
   the token that can push never sits in the cluster.
2. After the first push, set `card-support-mcp`, `fraud-scoring-api`, `fraud-drift-api` and `fraud-ml-train` to
   Public, so the cluster and compose pull without a login.
3. Keep `fraud-predictor` Private, because its images hold the model and its `reference_profile.json`
   ([serving.md](../ml-platform/serving.md#run-it)).
4. Compose runs the APIs and the ml image from their tag `latest`, which a green release moves. Before the first
   release, tag the newest image once, logged in with `GHCR_TOKEN`:
   `docker buildx imagetools create -t ghcr.io/cvinhnguyen/fraud-drift-api:latest ghcr.io/cvinhnguyen/fraud-drift-api:<commit>`.

## Gotchas

- `reading key: invalid pem block` at "Sign image": the Jenkins user could not read the cosign key file. Write the
  key file as the host user ([novel_supply_chain.md](novel_supply_chain.md#gotchas)).
- Agent runs started by an upstream pipeline stopped without deploying: `Changed?` tested
  `triggeredBy 'UpstreamCause'`, while the `build` step records a `BuildUpstreamCause`. Commit `b5bd125` added
  `triggeredBy 'BuildUpstreamCause'`
  ([`agents/Jenkinsfile.data-agents`
  L39-L44](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L39-L44)).

## Limits

- The trust boundary is the host's Docker socket. A Jenkinsfile can run any container, including one with the kind
  admin kubeconfig, so whoever can change a Jenkinsfile on `main` has the power of a cluster admin.
- `docker-proxy` still allows creating a container, so a DAG could start a privileged one.
