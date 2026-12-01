# Observability: metrics, logs and traces

**Status:** done with limits; runs in the kind namespace `monitoring`; last measured in one-hour windows of LLM, agent
and trace data.

One stack shows which service, call or log line is behind a slow answer or a failing tool, for the Layer 3 platform and
the Layer 2 Scoring API. Prometheus and Grafana hold the metrics, VictoriaLogs the logs and Jaeger the traces. NGINX
publishes the UIs at `https://grafana.<domain>`, `https://logs.<domain>` and `https://traces.<domain>`
([edge_security.md](edge_security.md)). agentgateway sees every LLM, MCP (Model Context Protocol) and A2A
(agent-to-agent) call, so the LLM and agent dashboards need no agent code. One support question is one trace; the one
pictured below has 28 spans over 4 services and took 10.6 s.

Code: [`infra/k8s/observability.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/observability.sh)
· [`infra/k8s/observability-values.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/observability-values.yaml)
· [`infra/k8s/monitors.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/monitors.yaml)
· [`infra/k8s/tracing.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tracing.yaml)
· [`infra/k8s/dashboards/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/k8s/dashboards)

![One conversation: 28 spans over 4 services in 10.6 s, the coordinator's LLM calls and its two sub-agent calls through the gateway](../images/obs_trace.png)

## Signals and tools

The stack is the O flow of the Layer 3 picture ([architecture.md](../architecture.md#system-diagram-layer-3)).
Prometheus scrapes the `/metrics` endpoints of agentgateway, the three MCP tool servers and the Scoring API. Vector
ships every pod's stdout to VictoriaLogs, and the gateway and the agents send spans over OTLP (the OpenTelemetry
protocol) to Jaeger. People read the results in Grafana, VictoriaLogs and Jaeger, and KEDA reads the Prometheus
metrics to scale the agents ([agents.md](../llm-platform/agents.md)).

| Signal | Tool | Where it comes from |
|---|---|---|
| Metrics | Prometheus + Grafana (kube-prometheus-stack 91.9.0) | node-exporter, kube-state-metrics, the MCP servers ([`services/card_support_mcp/chart/templates/servicemonitor.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/servicemonitor.yaml)), agentgateway's proxy and the Scoring API ([`infra/k8s/monitors.yaml` L5-L26](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/monitors.yaml#L5-L26)) |
| Logs | VictoriaLogs v1.53 + its Vector agent | every pod's stdout, kept 3 days ([`infra/k8s/observability.sh` L26-L30](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/observability.sh#L26-L30)) |
| Traces | Jaeger 2.21 (OTLP) | the gateway's tracing policy ([`infra/k8s/tracing.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tracing.yaml)) and the kagent agents ([`infra/k8s/llm-platform.sh` L52](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-platform.sh#L52)), joined by the W3C `traceparent` header |

Grafana loads its dashboards from ConfigMaps. The four dashboards of this platform are the `*.json` files in
[`infra/k8s/dashboards/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/k8s/dashboards);
[ab_testing.md](../llm-platform/ab_testing.md) covers the A/B tests one.

## Web API metrics

The dashboard "Card Support - Web API"
([`infra/k8s/dashboards/card-support-api.json`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/dashboards/card-support-api.json))
shows requests, failures (4xx and 5xx) and p95 latency per handler for the Scoring API and the MCP servers.
In the half hour shown, the MCP server got 710 requests and the Scoring API 7, with 13 failures from a test script:

![Web API dashboard before the split, last half hour: 710 requests to the card-support-mcp job, 7 to the Scoring API, 13 failures, p95 latency per handler](../images/obs_web_api.png)

## Compute metrics

kube-prometheus-stack's "Node Exporter / Nodes" dashboard shows CPU, memory, disk and network of the kind node, which
is the whole 8 GB Docker VM. The spike around 10:12 is the VM running out of page cache:

![Node Exporter dashboard: CPU, load, memory, disk and network of the kind node, with a load spike and disk reads around 10:12](../images/obs_compute_node.png)

## LLM telemetry

The dashboard "Card Support - LLM telemetry"
([`infra/k8s/dashboards/llm-telemetry.json`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/dashboards/llm-telemetry.json))
reads every number from agentgateway ([llm_platform.md](../llm-platform/llm_platform.md)):

| Rubric metric | Metric | Panel |
|---|---|---|
| tokens per request: input, output, total | `agentgateway_gen_ai_client_token_usage` | Tokens per request; Tokens in range |
| total round trip of a generation | `agentgateway_gen_ai_server_request_duration` | p50 / p95 |
| time to first token | `agentgateway_gen_ai_server_time_to_first_token` | p50 / p95 |
| (extra) time per output token | `agentgateway_gen_ai_server_time_per_output_token` | p50 |
| how often the PII (personal data) guardrail caught a prompt | `agentgateway_guardrail_checks_total{action="Mask"}` | masked per second, in range and as a share of checks |

In the hour shown, 48 requests went to Qwen3-8B, with 47.0k input tokens (33.9k from the prompt cache) and 2.24k
output tokens. The guardrail masked 8 requests (16.7% of checks):

![LLM telemetry over one hour: 48 requests to Qwen3-8B, 47.0k input tokens (33.9k from the prompt cache), 2.24k output tokens, round trip, TTFT, time per token, PII masking: 8 requests masked (16.7% of checks)](../images/obs_llm.png)

## Agent telemetry

The dashboard "Card Support - Agent telemetry"
([`infra/k8s/dashboards/agent-telemetry.json`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/dashboards/agent-telemetry.json))
covers these metrics:

| Rubric metric | Metric |
|---|---|
| calls per agent | `agentgateway_requests_total` on the agents' A2A backends |
| calls per MCP tool | `agentgateway_mcp_requests_total` by tool name |
| failures per tool call | `card_support_tool_calls_total{outcome="error"}`, plus non-2xx A2A responses |
| (extra) | tool calls by outcome, tool latency p95 (`card_support_tool_seconds`), agent replicas set by KEDA |

Each MCP server defines the counter `card_support_tool_calls_total` (by tool and outcome) and the histogram
`card_support_tool_seconds`
([`services/card_support_mcp/app/main.py`
L71-L74](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/main.py#L71-L74)).
One wrapper, `run`, counts and times every tool call
([`services/card_support_mcp/app/main.py`
L80-L93](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/main.py#L80-L93)):

```python
async def run(tool: str, call):
    """Run one tool call, counting it by outcome and timing it (agent telemetry)."""
    start = time.perf_counter()
    try:
        result = await call
    except Exception as e:
        calls.labels(tool, "error").inc()
        log.exception("tool %s failed", tool)
        # what the agent reads: some errors (httpx.ReadTimeout) have an empty message
        raise RuntimeError(f"{tool} unavailable: {type(e).__name__}") from e
    finally:
        latency.labels(tool).observe(time.perf_counter() - start)
    calls.labels(tool, "ok").inc()
    return result
```

In the hour shown, the tools ran 8 `get_card_data`, 5 `search_policy` and 4 `score_payment` calls with no failures.
KEDA kept 2 to 4 agent replicas, apart from a manual pause at 13:16:

![Agent telemetry over one hour: calls per agent (coordinator 2, card data agent 3, risk agent 1, risk-agent-b 1), 8 get_card_data, 5 search_policy and 4 score_payment calls, no failures, tool outcomes and latency, KEDA replicas between 2 and 4](../images/obs_agents.png)

## Logs

VictoriaLogs keeps every pod's lines with their Kubernetes labels for 3 days, searchable with LogsQL at
`/select/vmui`. The gateway's request lines carry a `trace.id`, the key into Jaeger:

![VictoriaLogs: 103 log lines of the MCP server and the gateway in 5 minutes, filtered by namespace card-support or agentgateway-system](../images/obs_logs.png)

## Traces

The gateway's spans come from one policy on the whole Gateway
([`infra/k8s/tracing.yaml`
L43-L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tracing.yaml#L43-L56)):

```yaml
# Gateway-wide (all routes): sample every request, a demo-sized load
apiVersion: agentgateway.dev/v1alpha1
kind: AgentgatewayPolicy
metadata:
  name: tracing
  namespace: agentgateway-system
spec:
  targetRefs: [{group: gateway.networking.k8s.io, kind: Gateway, name: agentgateway-proxy}]
  frontend:
    tracing:
      url: http://jaeger.monitoring.svc.cluster.local:4318
      protocol: HTTP
      path: /v1/traces
      randomSampling: "true"
```

Jaeger's search finds 4 coordinator traces in the last hour, with 17 to 28 spans and 5.1 s to 10.6 s each:

![Jaeger search: 4 traces of the coordinator in the last hour, 17 to 28 spans, 5.1 s to 10.6 s](../images/obs_traces_search.png)

The first of them is the trace pictured at the top: 10.6 s over 4 services. The coordinator asks both agents,
which run in parallel through the gateway, then writes the answer.

## Run it

Run the script after `llm-platform.sh`. Until `infra/k8s/edge.sh` has run, reach the UIs through a port-forward:

```bash
sh infra/k8s/observability.sh
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80              # Grafana: user admin, GRAFANA_ADMIN_PASSWORD
kubectl -n monitoring port-forward svc/victoria-logs-victoria-logs-single-server 9428:9428   # VictoriaLogs: /select/vmui
kubectl -n monitoring port-forward svc/jaeger 16686:16686                      # Jaeger
```

## Gotchas

- No new log lines after VictoriaLogs restarts: Vector backs off and stays idle. Restart it with
  `kubectl -n monitoring rollout restart ds/victoria-logs-vector`.
- `/api/services` answers 404 on Jaeger: Jaeger 2 serves its API under `/api/v3/...`.
- Grafana restarts on failed liveness probes: at 384Mi its search API times out. Give it 640Mi
  ([`infra/k8s/observability-values.yaml`
  L15-L17](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/observability-values.yaml#L15-L17)).

## Limits

- Jaeger keeps at most 20,000 traces in memory
  ([`infra/k8s/tracing.yaml`
  L20](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tracing.yaml#L20)),
  so a restart empties it.
- The Web API screenshot predates the split into three MCP servers. It was not retaken because the 8 GB Docker VM ran
  out of memory with Grafana running (2026-10-24).

Coursework rubric: A46 to A51.
