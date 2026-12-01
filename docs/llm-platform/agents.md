# Card support agents, MCP servers and agent gateway

**Status:** done with limits; kagent 0.10.3 agents, three MCP servers and agentgateway on the kind cluster; last
measured on the 2026-11-12 support chat and failure checks.

Layer 3, the large language model (LLM) and agent platform, helps support workers answer customers' card questions,
such as "why was my payment declined?" or "what does a withdrawal abroad cost?". A coordinator agent asks two
specialists, the card data agent and the risk agent, which call three tool servers over MCP (the Model Context
Protocol); every call goes through agentgateway, which checks the caller's key and allows only what that caller needs
(the A flow of Layer 3 in [architecture.md](../architecture.md#layer-3-the-llm-and-agent-platform-left-panel),
[numbered arrows](../architecture.md#numbered-arrows-layer-3)). In the tests each gateway route accepted only its own
key. Under load the coordinator and the risk agent scaled from 2 to 4 replicas over 31 conversations, with 0 failures.

Code: [`agents/chart/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/agents/chart) ·
[`services/card_support_mcp/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/card_support_mcp) ·
[`agents/registry/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/agents/registry) ·
[`infra/k8s/llm-platform.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-platform.sh)

```mermaid
flowchart LR
    b["support user<br/>support.&lt;domain&gt;"] --> n["NGINX Ingress<br/>login, rate limit"]
    n --> u["support-chat<br/>adds the support-app key"]
    u -->|"question (A2A)"| g1["agentgateway<br/>/a2a/coordinator"]
    g1 --> c["coordinator"]
    c -->|"sub-task (A2A)"| g2["agentgateway<br/>agent-to-agent route"]
    g2 --> d["card-data-agent"]
    g2 --> r["risk-agent (+ risk-agent-b)"]
    d -->|"MCP"| m1["agentgateway<br/>/mcp/card-data"]
    r -->|"MCP"| m2["agentgateway<br/>/mcp/fraud-score"]
    r -->|"MCP"| m3["agentgateway<br/>/mcp/policy-rag"]
    m1 --> s1["card-data-mcp<br/>2 pods"]
    m2 --> s2["fraud-score-mcp<br/>2 pods"]
    m3 --> s3["policy-rag-mcp<br/>2 pods"]
    s1 -->|"card features"| f[("Feast online: Redis")]
    s1 -->|"chunk by id"| k[("Feast online: pgvector")]
    s2 -->|"payment"| sa["Fraud Scoring API -> KServe"]
    s3 -->|"question"| e["llama.cpp embeddings"]
    s3 -->|"nearest chunks"| k
```

## Agents and tools

Each rubric item that asks for a tool has its own MCP server:

| Agent | Tools (MCP server) | Rubric | Release, pipeline |
|---|---|---|---|
| card-data-agent | `get_card_data`, `get_policy_chunk` (`card-data-mcp`) | A16: a Web API that reads a user's data from the online feature store and a RAG chunk by id | `card-support-data-agents`, [`agents/Jenkinsfile.data-agents`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents) |
| risk-agent (and its A/B variant risk-agent-b) | `score_payment` (`fraud-score-mcp`), `search_policy` (`policy-rag-mcp`) | A22, tool 1: the call to the ML inference service; tool 2: RAG over the ingested chunks | same release |
| coordinator | the two agents above, over A2A | | `card-support-coordinator`, [`agents/Jenkinsfile.coordinator`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.coordinator) |

The coordinator combines the specialists' answers, and every agent writes its part with the LLM on route `/v1`
([llm_platform.md](llm_platform.md)). One Helm chart renders declarative kagent 0.10.3 Agents from one values file per
release
([values-data-agents.yaml L5-L19](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/values-data-agents.yaml#L5-L19)).
Each Agent carries its system prompt inline, read from Langfuse at deploy time, with the prompt version in an
annotation ([cicd.md](../operations/cicd.md#agents)). The eval gate checks each release
([novel_eval_gate.md](novel_eval_gate.md)).

## Who may call what

At every hop the gateway checks the caller's key against these rules and limits the rate. The keys come from Vault as
Kubernetes Secrets.

| Key of | May call only |
|---|---|
| `support-app` (the support chat, the coordinator pipeline's smoke test) | `/a2a/coordinator` |
| `coordinator` (the coordinator, CI's smoke test and eval gate) | the internal agent route |
| `card-data-agent` | `/mcp/card-data` |
| `risk-agent` | `/mcp/fraud-score` and `/mcp/policy-rag` |
| the agents' LLM key | `/v1`, with personal data masked |

## MCP gateway

Each MCP server is reachable only on its own gateway route, `/mcp/<server>`. kagent reaches it as a
[RemoteMCPServer](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/mcp-servers.yaml)
that sends the key of the server's agent.

| Policy | Setting | Why |
|---|---|---|
| Authentication | `apiKeyAuthentication: Strict`, keys stored as SHA-256 hashes | a caller with no key gets 401 |
| Tool authorization | only the key of the server's agent, per route | least privilege; other agents do not even see the tools in `tools/list` |
| Rate limit | 300 requests a minute, burst 50, per server | a looping agent cannot flood the stores |
| Session routing | `Stateless` | any replica answers any call |

The policy, from
[gateway.yaml L30-L53](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/gateway.yaml#L30-L53):

```yaml
# Callers need an API key from agentgateway-api-keys, and the route has a request rate limit. Only the key of this
# server's agent sees its tools: the rule runs once per tool, in tools/list and in tools/call. Any other key, even a
# valid one, sees no tool here.
apiVersion: agentgateway.dev/v1alpha1
kind: AgentgatewayPolicy
metadata:
  name: {{ .Release.Name }}
  namespace: {{ $ns }}
spec:
  targetRefs: [{group: gateway.networking.k8s.io, kind: HTTPRoute, name: {{ .Release.Name }}}]
  traffic:
    apiKeyAuthentication:
      mode: Strict
      configMapSelector: {matchLabels: {agentgateway.dev/apikey: "true"}}
    rateLimit:
      local:
        - {requests: {{ .Values.gateway.rateLimit.requests }}, unit: Minutes, burst: {{ .Values.gateway.rateLimit.burst }}}
  backend:
    mcp:
      authorization:
        action: Allow
        policy:
          matchExpressions:
            - {{ printf "apiKey.user_id == %q" (required "agent: the gateway key user allowed to use these tools" .Values.agent) | quote }}
```

In a test, a route without a key answered 401, and only the server's own agent key listed its tools:

![MCP routes: no key 401; on each of the three routes only that server's agent key lists its tools, every other key lists none; the risk agent's key calling get_card_data gets Unknown tool](../images/mcp3_gateway.png)

## A2A gateway

kagent's `proxy.url`
([`infra/k8s/llm-platform.sh`
L51](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-platform.sh#L51))
sends every agent-to-agent (A2A) call to the gateway instead of to the other agent's Service. The chart adds two routes
([`agents/chart/templates/a2a-gateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/a2a-gateway.yaml)):

| Route | Policy |
|---|---|
| `card-support-data-agents-internal` (header `x-kagent-host`) | `apiKey.user_id in ["coordinator"]`, 120 requests a minute (burst 20), 300 s timeout |
| `a2a-coordinator` (`/a2a/coordinator`) | `apiKey.user_id == "support-app"`, same rate limit |

The gateway also rewrites each agent card's URL to its own and runs the risk agent's A/B split
([ab_testing.md](ab_testing.md)). In a live check each route accepted only its own key, and a pod calling an agent
(such as `coordinator:8080`) or an MCP server directly timed out:

![A2A routes: /a2a/coordinator accepts only the support-app key, the internal route only the coordinator's key; the card URL is rewritten to the gateway](../images/gateway_a2a.png)

## Support chat (gateway first)

Support users ask on `https://support.<domain>` (basic auth), and agentgateway is the first service behind NGINX
([edge_security.md](../operations/edge_security.md)):

| Hop | From | To | Checks |
|---|---|---|---|
| 1 | browser | NGINX Ingress `support-chat`, host `support.<domain>` | HTTPS, basic auth, 5 requests a second per IP (burst 20) |
| 2 | NGINX | Service `support-chat`, port 8080 | serves the page, forwards only `POST /a2a/coordinator`, swaps the login header for the `support-app` key |
| 3 | support-chat | Service `agentgateway-proxy`, HTTPRoute `a2a-coordinator` | as in [A2A gateway](#a2a-gateway) |
| 4 | agentgateway | Service `coordinator`, port 8080 | the agents' NetworkPolicy lets in only the gateway and the kagent controller |
| 5 | coordinator | agentgateway again, for the other agents, the MCP routes and route `llm` | as in [Who may call what](#who-may-call-what) |

The chat is one template,
[`agents/chart/templates/support-chat.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/support-chat.yaml):
the stock `nginxinc/nginx-unprivileged` image with a ConfigMap for the page and proxy, so there is no image to build.
nginx reads the `support-app` key from a Secret at start, so the browser never gets it. The kagent UI at
`agents.<domain>` is the admin and test console and cannot take this path. kagent 0.10.3 applies `proxy.url` only to
the agents' own calls and sends a UI chat straight to the agent's Service.

A check on 2026-11-12 confirmed the path: a `message/send` from the page reached the coordinator through route
`a2a-coordinator`, and on `/a2a/coordinator` no key got 401 and the coordinator's key 403.

## Network policies

An agent can reach an MCP server, the model server or another agent only through the gateway:

| Pods | Accept connections from | May open connections to | Policy |
|---|---|---|---|
| agents | the gateway proxy and the kagent controller | DNS, the gateway, the kagent controller and Jaeger ([observability.md](../operations/observability.md)) | [`agents/chart/templates/networkpolicy.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/networkpolicy.yaml) |
| support chat | only the NGINX Ingress Controller | only DNS and the gateway | [support-chat.yaml](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/support-chat.yaml) |
| each MCP server | only the gateway, Prometheus and its own namespace; card-data also from NGINX | not limited (ingress policy only) | [`services/card_support_mcp/chart/templates/networkpolicy.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/networkpolicy.yaml) |

## The three MCP servers

[`services/card_support_mcp/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/card_support_mcp)
is one FastAPI code base run as three servers, and `MCP_SERVER` picks which tools the app registers. Agents call the
tools over MCP on `/mcp`, and people and tests call them as REST routes under `/v1`. Every handler is `async`, and the
embedding and Scoring API clients each use one pooled `httpx.AsyncClient`
([`services/card_support_mcp/app/clients.py`
L88-L122](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/clients.py#L88-L122)).
Feast has no async API for pgvector, so those reads run in `asyncio.to_thread` and one slow search does not block other
requests ([load test](../operations/testing.md#load-test-locust-1)).

| Server | REST | Reads | `/readyz` checks | Secret |
|---|---|---|---|---|
| card-data | `GET /v1/cards/{card_id}`, `GET /v1/chunks/{chunk_id}` | Feast `card_fraud` (Redis, [feature store](../ml-platform/feature_store.md)): profile, 30/90/180-day stats, real-time activity; Feast `card_support_kb` (pgvector): one [RAG pipeline](rag_pipeline.md) chunk | Redis and pgvector | `card-data-mcp` |
| fraud-score | `POST /v1/score` | the Layer 2 Fraud Scoring API ([serving.md](../ml-platform/serving.md)) | the Scoring API's `/healthz` | none |
| policy-rag | `POST /v1/search` | llama.cpp embeddings, pgvector (nearest chunks, re-ranked by cosine) | pgvector and the embedding server | `policy-rag-mcp` |

The split is one table in
[`services/card_support_mcp/app/main.py`
L39-L44](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/main.py#L39-L44):

```python
# server -> (its tools, the adapters those tools use: built at start-up and checked by /readyz)
SERVERS = {
    "card-data": ({"get_card_data", "get_policy_chunk"}, ("features", "knowledge")),
    "fraud-score": ({"score_payment"}, ("scoring",)),
    "policy-rag": ({"search_policy"}, ("knowledge", "embedder")),
}
```

A server builds only the adapters its tools use, so fraud-score never imports Feast and holds no store password. One
image serves all three servers because they share code and are released together
([cicd.md](../operations/cicd.md#mcp-servers)).

### FastAPI and pydantic validation

Every input and output is a pydantic model or a constrained parameter
([schemas.py L64-L87](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/schemas.py#L64-L87)):

| Input | Rule |
|---|---|
| card and chunk ids | must match their patterns |
| amount | a whole number of VND above 0 and at most 10 billion |
| channel | an enum |
| search | 1 to 10 chunks |

The MCP tools carry the same rules in their input schema, so a bad argument from an agent becomes a tool error before
any store is read; over REST it gets a 422. card-data's OpenAPI page is at `https://api.<domain>/docs`, behind basic
auth:

![FastAPI OpenAPI page of the card-data server: GET /v1/cards/{card_id}, GET /v1/chunks/{chunk_id}, /healthz, /readyz and the pydantic schemas](../images/mcp3_docs.png)

The card endpoint shows its path rule (`pattern: ^[A-Za-z0-9_-]{1,64}$`) and response model:

![FastAPI OpenAPI page: card_id is required and must match ^[A-Za-z0-9_-]{1,64}$; the 200 response is the CardData model](../images/mcp3_docs_card.png)

Through a port-forward, a known card answers 200, invalid input 422 with pydantic's reason, and another server's
route 404:

![Git Bash: health and readiness of card-data, 200 for a card and a chunk, 422 for a malformed id, a bad payment and k=11, 404 for /v1/search on fraud-score](../images/mcp3_validate.png)

### Health checks for Kubernetes

| Endpoint | Checks | Probe |
|---|---|---|
| `/healthz` | answers while the process serves requests, never checks a dependency | startup and liveness |
| `/readyz` | the dependencies of this server's tools | readiness |

A down store or upstream takes the pods out of traffic without a restart, because the fault is outside the pod. The
probes are in
[`services/card_support_mcp/chart/templates/deployment.yaml`
L40-L50](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/deployment.yaml#L40-L50).
With the Scoring API stopped, both fraud-score pods went 0/1 Ready with 0 restarts: `/healthz` answered 200 and
`/readyz` 503. With the Scoring API back, the pods were Ready again:

![Git Bash: scoring-api stopped, the fraud-score pods go 0/1 Ready without a restart, /healthz 200 and /readyz 503; scoring-api started, the pods are Ready again](../images/mcp3_ready.png)

### Helm releases, rolling update and rollback

One chart,
[`services/card_support_mcp/chart/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/card_support_mcp/chart),
installs three releases in namespace `card-support`, one values file per server, each with 2 replicas (card-data 2 to
4, [autoscaled](#autoscaling-the-card-data-server-keda)). Rolling updates use `maxUnavailable: 0`
([deployment.yaml L13-L16](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/deployment.yaml#L13-L16)),
so a new pod must pass `/readyz` before an old one stops. MCP sessions are stateless, so a rolling update does not
break a conversation.

The pipeline installs the releases one at a time with `helm upgrade --install --atomic`
([`services/card_support_mcp/Jenkinsfile`
L71-L92](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile#L71-L92)).
Helm rolls back a release whose pods do not get Ready, and the pipeline stops before the next server. The pipeline also
rolls back a release that an aborted build left `pending-*`, and when a later step fails or the build is aborted it
rolls back the releases it already upgraded. The three releases in the cluster:

![Git Bash: helm list with the three releases, their Deployments and Services, 2 pods each, MCP_SERVER of one pod and the probes](../images/mcp3_k8s.png)

Two release tests ran while a client called through the gateway:

| Test | What was done | Result |
|---|---|---|
| Automatic rollback, fraud-score | a release pointing at a Scoring API that does not exist (`--atomic --timeout 90s`) | after 90 s Helm rolled the release back; the two old pods served all 337 calls with 200 |
| Rolling update, policy-rag | one setting changed | the upgrade took 29 s, and all 72 calls answered 200 |

![Git Bash: a release of fraud-score whose pods never get Ready is rolled back by --atomic; helm history shows the failed revision and the rollback; every call made meanwhile answered 200](../images/mcp3_rollback.png)

![Git Bash: a rolling update of policy-rag with calls running through the gateway; the rollout history and the new pods; every call answered 200](../images/mcp3_rolling.png)

### Autoscaling the card-data server (KEDA)

card-data is also the public Web API, which NGINX limits only per client IP, so it can outgrow two replicas. Its
release adds a KEDA (Kubernetes Event-driven Autoscaling) ScaledObject with a Prometheus trigger
([scaledobject.yaml L18-L24](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/scaledobject.yaml#L18-L24)).
fraud-score and policy-rag are reached only through the gateway and keep a fixed 2 replicas.

| Setting | Value | Why |
|---|---|---|
| What KEDA counts | `http_requests_total` of the server's pods, without health and metrics paths | covers MCP through the gateway and REST through NGINX |
| Threshold | 15 requests per second per replica, 2 to 4 replicas | a pod at about 13 requests per second used about its CPU request, 100m |
| `replicas` | unset on the Deployment when autoscaling is on | a Helm upgrade does not reset what KEDA set |

On 2026-10-25 locust sent 12,830 requests in 4 minutes (53.6 per second) with 0 failures and a p95 latency
(95th percentile) of 27 ms
([report](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_card_data_scaling.html)).
Each request opened a new connection (`NEW_CONNECTION=1`), because kube-proxy picks a pod per connection.

| Moment | Requests/s (all pods) | Replicas | Per pod |
|---|---:|---:|---|
| before the load | 0 | 2 | idle |
| 45 s into the load | about 50 | 2, then 4 | 25 to 27 requests/s |
| 3.5 minutes into the load | 54 | 4 | 13.0 to 13.8 requests/s |
| 5 minutes after the load | 0 | 4, then 3, then 2 | idle |

During the load, the HPA (Horizontal Pod Autoscaler) that KEDA created read 13.5 requests per second per replica
against a target of 15:

![Git Bash during the load: ScaledObject active, HPA 13545m/15 with 4 replicas, 4 pods, requests per second and CPU per pod from Prometheus, the SuccessfulRescale event to 4](../images/mcp_keda_load.png)

![Git Bash after the load: locust summary with 0 failures, the HPA back at 2 replicas, the rescale events 4 to 3 to 2](../images/mcp_keda_after.png)

## The agents: replicas, autoscaling, sandbox

kagent runs each Agent as a Deployment. The chart leaves `replicas` unset, and a KEDA ScaledObject per agent scales it
from 2 to 4 replicas on the agent's A2A request rate through the gateway. The target is 0.04 requests per second per
replica, about 1.6 conversations in flight at about 40 s each
([`agents/chart/values.yaml`
L19-L27](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/values.yaml#L19-L27)).
Replicas add no LLM capacity, since one GPU sits behind llm-d; they keep a slow conversation from blocking the next.
The trigger of the template
[scaledobjects.yaml L1-L24](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/scaledobjects.yaml#L1-L24):

```yaml
  # KEDA checks the request rate every 15 s. Scale-down waits out the HPA's 5-minute stabilization window;
  # cooldownPeriod applies only to scale-to-zero.
  pollingInterval: 15
  triggers:
    - type: prometheus
      metadata:
        serverAddress: {{ $as.prometheus }}
        query: sum(rate(agentgateway_requests_total{backend="{{ $.Values.gateway.namespace }}/agent-{{ $name }}"}[1m]))
        threshold: {{ $as.requestsPerSecond | quote }}
        ignoreNullValues: "true"
```

The four Agents in the cluster, counting risk-agent-b:

![kubectl: the four Agents Ready, two replicas each, their ScaledObjects (min 2, max 4), the three MCP tool servers and the network policies](../images/agents_k8s.png)

In the scaling tests, locust sent conversations to `/a2a/coordinator`:

| Run | Load | Conversations | Result |
|---|---|---|---|
| [`locust_agents_scaling.html`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_agents_scaling.html) | 6 users for 3 min 41 s | 31, 0 failures | coordinator and risk agent 2 to 4 replicas, card data agent 2 to 3, back down after the load |
| [`locust_agents_a2a.html`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_agents_a2a.html) | 6 users, 5 minutes | 37, 0 failures | p95 85 s |
| 2026-10-21, locust on the kind network | 6 users for 3 minutes | 18, 0 failures | coordinator at 4 replicas, risk-agent-b at 3 |

In the 2026-10-21 run, the HPAs scaled on the request rate through the gateway:

![locust summary, the HPAs after the run, and the SuccessfulRescale events: coordinator 2 to 3 to 4, risk-agent-b 2 to 3](../images/keda_agents_scaling.png)

### Sandboxed agents on Agent Substrate (warm-up)

The chart also renders every agent as a SandboxAgent with the same prompt, tools and model config
([`agents/chart/templates/sandboxagents.yaml`
L1-L22](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/sandboxagents.yaml#L1-L22)).
Each conversation then runs in its own gVisor sandbox on Agent Substrate 0.0.9. It is restored from a warm snapshot,
so there is no cold start, and can reach only the gateway and the kagent controller.

All sandboxed agents share the worker pool `kagent-default`, here a single worker
([llm-platform.sh L53-L57](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-platform.sh#L53-L57)).
A worker runs one conversation at a time, so a fleet needs one worker per concurrent conversation. On one worker,
three agents asked one after the other answered in 8 to 28 s each; asked at once, all answered within 61 s:

![One gVisor worker serving three sandboxed agents, one after the other (8 to 28 s each) and three at once (all answered within 61 s)](../images/substrate_one_worker.png)

## Chat with the agents (kagent UI)

The kagent UI's chat skips the gateway ([Support chat](#support-chat-gateway-first)). At `https://agents.<domain>` it
lists the agents and their sandboxed copies:

![kagent UI: the four agents and their sandboxed copies (lock icon)](../images/agents_kagent_ui.png)

It also lists the three MCP servers and their 4 tools:

![kagent UI: the three MCP tool servers and their tools, 3 servers and 4 tools](../images/mcp3_kagent_servers.png)

In a chat on 2026-10-24 the coordinator asked both specialists and answered that a 2,500,000 VND point-of-sale (POS)
payment would be approved:

![A chat with the coordinator on 2026-10-24: it asks the card data agent and the risk agent, then answers: 3 payments in the last 30 days, and a 2,500,000 VND POS payment would be approved](../images/agents_ui_chat.png)

On the risk agent's side, the A/B split chose `risk-agent-b`, which made one `score_payment` call:

![kagent UI: the risk agent's activity in the chat, one score_payment tool call and the answer of risk-agent-b](../images/agents_ui_chat_tool.png)

## When a specialist fails

Two runs on 2026-11-12 with the embedding server off asked the coordinator, through
`https://support.<domain>/a2a/coordinator`, about a declined 2,500,000 VND online payment on card `card_d10f799f`: its
recent activity and its risk score. The first answer came back in 13.4 s with the card's activity and a note that the
risk score was unavailable, because `/mcp/policy-rag` answered 500. The second wrote that the risk "may be high" and a
payment can be disputed "within 7 days", although no score was computed and the dispute policy gives 60 days.

The coordinator's prompt ([`agents/chart/prompts/coordinator.md`](../../agents/chart/prompts/coordinator.md)) now says
every fact must come from a specialist and the coordinator knows no bank policy itself, so it reports everything a
failed specialist covers as not checked. `run_eval.py --mode down` gives the model the prompt, a card data answer and
a risk agent failure, and passes the answer only if it reports the failure with no risk level or deadline of its own:

```sh
GATEWAY=http://<gateway> AGW_KEY=... python agents/eval/run_eval.py --mode down
```

Results on the chat model, 2026-11-12:

| Prompt | Declined payment, "how long to dispute?" | "What is the foreign transaction fee?" |
|---|---|---|
| before the fix | fail | fail |
| first rule only ("say the part could not be checked") | fail: wrote "14 days ... as per document#section 12.3" | ok |
| final rule (also: no policy knowledge of its own) | ok | ok |

The final prompt still passes "60 days (dispute_policy#2)" through when the risk agent works. Deployed as prompt v2
from Langfuse, it answered the same question in 32 s with policy-rag still down and reported the missing parts. Route
`llm` sent the model calls to version B, Qwen3.8-27B on Groq (weights 0/100 for the test, 100/0 after), because the
local model could not run next to the cluster that night ([ab_testing.md](ab_testing.md)):

> **Risk score and the dispute policy — not available right now**
> I wasn't able to complete the fraud/risk check on that payment, so I can't tell you how that 2,500,000 VND
> transaction would score or the specific reason it was declined. For the same reason I can't give you the policy
> details on disputing a declined payment (eligibility, deadline, or process) — I don't want to quote a number or
> rule I haven't verified. Please check back with us in a little while so we can run that check for you.

## Agent registry

agentregistry 0.4.0 keeps the catalog of agents, their versions and the MCP servers they use. The catalog is code,
[`agents/registry/catalog.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/registry/catalog.yaml),
published with `arctl apply`. The UI at `https://registry.<domain>` lists the three agents, the three MCP servers at
0.2.0, and the servers each agent uses:

![agentregistry: the three agents](../images/registry_agents.png)

![agentregistry: the three MCP servers the agents use, each at 0.2.0](../images/registry_mcp_server.png)

![agentregistry: the raw record of risk-agent 0.2.0 with its two MCP servers](../images/registry_risk_agent.png)

## Run it

Everything runs on kind: the agents in namespace `kagent`, the MCP servers in `card-support`, agentgateway in
`agentgateway-system`, Agent Substrate in `ate-system` and agentregistry in `agentregistry`. The pipelines deploy all
of this ([cicd.md](../operations/cicd.md#agents)). To deploy by hand, run these commands from the repo root after
[`infra/k8s/up.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/up.sh).
A manual deploy uses the prompts in
[`agents/chart/prompts/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/agents/chart/prompts);
the pipeline uses the Langfuse prompts labelled `production`.

```bash
sh infra/k8s/llm-platform.sh     # agentgateway, llm-d, kagent 0.10.3, Agent Substrate 0.0.9, KEDA, agentregistry 0.4.0
# the three MCP servers, one release each; <tag> = an image tag the Jenkins pipeline built, pushed and signed
# (the git commit, e.g. `helm -n card-support get values card-data-mcp`), since Kyverno admits only signed images
helm upgrade --install card-data-mcp   services/card_support_mcp/chart -f services/card_support_mcp/chart/values-card-data.yaml   -n card-support --atomic --timeout 4m --set image.tag=<tag>
helm upgrade --install fraud-score-mcp services/card_support_mcp/chart -f services/card_support_mcp/chart/values-fraud-score.yaml -n card-support --atomic --timeout 4m --set image.tag=<tag>
helm upgrade --install policy-rag-mcp  services/card_support_mcp/chart -f services/card_support_mcp/chart/values-policy-rag.yaml  -n card-support --atomic --timeout 4m --set image.tag=<tag>
# the agents, two releases
helm upgrade --install card-support-data-agents agents/chart -n kagent -f agents/chart/values-data-agents.yaml
helm upgrade --install card-support-coordinator agents/chart -n kagent -f agents/chart/values-coordinator.yaml
arctl apply -f agents/registry/catalog.yaml      # the agent registry's catalog
```

## Gotchas

- The first upgrade with autoscaling on drops card-data to 1 replica for a few seconds, because without `replicas`
  Kubernetes uses its default of 1 until the HPA sets 2. Later upgrades are not affected.
- After a reboot a sandboxed conversation hangs, because the Substrate Valkey cluster keeps its old pod IPs.
  Re-introduce the Valkey nodes (`CLUSTER MEET`), then restart the Agent Substrate (ATE) components, the worker pool
  and the kagent controller.
- KEDA does not scale although the total rate is above the threshold, because it compares the rate per replica
  (`AverageValue`). Use a low per-replica threshold, as the agents do.
- `score_payment` fails with `String should match pattern` when the PII (personal data) guardrail turns a number into
  `<PHONE_NUMBER>` and the model passes it as `device_id`. The agent gets a tool error, never a wrong score.
- A chat asking for a fee and a payment check together ended once in a system error (2026-10-24). The A/B split is
  per call, so one session can reach both `risk-agent` and `risk-agent-b`, and one of them fails to create the
  session. Fix: a session key the gateway can hash on.
- One slow upstream fails every risk agent question. A failing `/readyz` takes out all replicas, and the risk agent
  connects to all its MCP servers for every question (22 failures in 28 s on 2026-10-24,
  [novel_eval_gate.md](novel_eval_gate.md#proof)). Checking the upstream only in the startup probe would keep the
  `helm --atomic` rollback without failing questions.

## Limits

- The real chat with the local Qwen3-8B and the risk agent down is still untested.
- A full answer with a real score and a policy chunk is also untested. It needs all three MCP servers ready.

Coursework rubric: A8, A16 to A27.
