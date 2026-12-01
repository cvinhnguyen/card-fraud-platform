# A/B testing (agents and LLM versions)

**Status:** done; runs on kind at agentgateway; the LLM canary stopped on 2026-10-21.

An A/B test gives a new model config or large language model (LLM) version a share of the current one's live traffic,
so a worse model cannot spoil every conversation. Two tests ran at agentgateway, one on the risk agent's model config
and one on the LLM behind route `llm`, whose version B was Qwen3.8-27B on Groq's hosted model API. Both kept A: the
agent's B answered 7 of 12 eval questions to A's 8, and the LLM's B, as accurate and about 4x faster, failed on live
agent traffic. The fraud model has its own A/B test
([serving.md](../ml-platform/serving.md#ab-test-of-the-fraud-model)).

Code: [`agents/chart/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/agents/chart) ·
[`infra/k8s/agentgateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml) ·
[`infra/k8s/dashboards/ab-tests.json`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/dashboards/ab-tests.json) ·
[`agents/eval/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/agents/eval)

```mermaid
flowchart LR
    co["coordinator"] -->|"A2A, x-kagent-host: risk-agent"| gw["agentgateway"]
    gw -->|"50 % (100 % since the test ended)"| ra["risk-agent<br/>global model config"]
    gw -->|"50 % (0 %, header x-agent-variant: b)"| rb["risk-agent-b<br/>temperature 0.2, max 512 tokens"]
    ra & rb -->|"/v1 (every agent)"| llm["route llm"]
    llm -->|"80 % (100 % since the canary stopped)"| a["Qwen3-8B<br/>llama.cpp via llm-d"]
    llm -->|"20 % (0 %, header x-llm-variant: b)"| b["Qwen3.8-27B<br/>Groq"]
```

## Traffic split

The gateway in `agentgateway-system` takes the coordinator's A2A (agent-to-agent) calls to the agents in `kagent` and
every agent's LLM calls ([agents.md](agents.md), [llm_platform.md](llm_platform.md)). On the
[Layer 3 diagram](../architecture.md#system-diagram-layer-3) this is arrow A7, and the test dashboard is O3.

A variant is a second backend behind the same route: `risk-agent-b`, or the 27B model on Groq. Callers change nothing.
The gateway splits calls by weight, 50/50 for the agent test and 80/20 for the LLM test, and a header
(`x-agent-variant`, `x-llm-variant`) pins a call to one side. A Grafana dashboard compares the sides on live traffic.
`run_eval.py` asks the eval questions pinned to A and then to B, and the weights then move to the winner. The CD
(continuous delivery) eval gate reuses these questions and their scoring ([novel_eval_gate.md](novel_eval_gate.md)).

## Agent model config (risk-agent A vs B)

The test is set by `abTests` in [`agents/chart/values-data-agents.yaml`
L30-L37](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/values-data-agents.yaml#L30-L37):

```yaml
# A/B test of the risk agent's model config: B samples near-greedily and caps its answers (the global config leaves
# llama.cpp's defaults: temperature 0.8, no cap). The test ran at weight 50 (half of the coordinator's calls to
# risk-agent-b); B lost (docs/llm-platform/ab_testing.md), so it gets no live calls and stays reachable with header
# x-agent-variant: b for later evaluations. Delete the entry to remove risk-agent-b.
abTests:
  risk-agent: {variant: risk-agent-b, modelConfig: qwen3-8b-precise, weight: 0}
modelConfigs:
  qwen3-8b-precise: {temperature: "0.2", maxTokens: 512}
```

The chart makes `risk-agent-b` as a copy of `risk-agent` ([`agents/chart/templates/_helpers.tpl`
L1-L9](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/_helpers.tpl#L1-L9)).
It differs only in the ModelConfig `qwen3-8b-precise`: temperature 0.2 and at most 512 output tokens, against
llama.cpp's defaults (temperature 0.8, no cap). For each agent in `abTests`, the A2A route template writes three
rules: pinned to A, pinned to B, and the weighted split
([a2a-gateway.yaml L30-L49](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/a2a-gateway.yaml#L30-L49)).
The LLM route below has the same three rules.

## LLM version (route `llm`: Qwen3-8B vs Qwen3.8-27B)

Both versions are configured in
[`infra/k8s/agentgateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml):

| Version | Model | Backend |
|---|---|---|
| A | Qwen3-8B Q4_K_M on llama.cpp | the llm-d InferencePool ([agentgateway.yaml L18-L31](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml#L18-L31)) |
| B | Qwen3.8-27B on Groq | an OpenAI-compatible `AgentgatewayBackend`, key `llm-groq` from Vault ([agentgateway.yaml L36-L57](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml#L36-L57)) |

The route sent 20 % of model calls to B as a canary, a small share of live traffic that tries the new version first.
Callers keep sending model `qwen3-8b`, and the B backend replaces it with `qwen/qwen3.8-27b` for Groq. The route's
rules today
([agentgateway.yaml L70-L84](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml#L70-L84)):

```yaml
  rules:
    - matches: [{path: {type: PathPrefix, value: /v1}, headers: [{name: x-llm-variant, value: a}]}]
      backendRefs: [{group: agentgateway.dev, kind: AgentgatewayBackend, name: qwen3-8b}]
      timeouts: {request: 300s}
    - matches: [{path: {type: PathPrefix, value: /v1}, headers: [{name: x-llm-variant, value: b}]}]
      backendRefs: [{group: agentgateway.dev, kind: AgentgatewayBackend, name: qwen3-8-27b-groq, filters: [{type: RequestHeaderModifier, requestHeaderModifier: {set: [{name: User-Agent, value: agentgateway}]}}]}]
      timeouts: {request: 300s}
    # Canary stopped on 2026-10-21 (docs/llm-platform/ab_testing.md): at 20 % the dashboard showed B refusing agent calls (429, the
    # free tier's output tokens a minute). B stays reachable with the header; raise its weight again on a paid tier.
    - matches: [{path: {type: PathPrefix, value: /v1}}]
      backendRefs:
        - {group: agentgateway.dev, kind: AgentgatewayBackend, name: qwen3-8b, weight: 100}
        - {group: agentgateway.dev, kind: AgentgatewayBackend, name: qwen3-8-27b-groq, weight: 0,
           filters: [{type: RequestHeaderModifier, requestHeaderModifier: {set: [{name: User-Agent, value: agentgateway}]}}]}
      timeouts: {request: 300s}
```

The route's policy
([agentgateway.yaml L86-L123](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml#L86-L123))
checks the API key, applies rate limits and masks personal data (PII) for both versions. A phone number reaches
Groq as `<masked>`.

## Live dashboard

The Grafana dashboard "Card Support - A/B tests"
([`infra/k8s/dashboards/ab-tests.json`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/dashboards/ab-tests.json),
[observability.md](../operations/observability.md)) shows A in blue and B in orange. It compares calls per minute,
latency p50 (the median) and error share, plus tokens per call for the LLM versions. Calls in range were 25.2 / 18.2
for the agent and 108 / 30.2 for the LLM:

![A/B tests dashboard: risk-agent A vs B and Qwen3-8B vs Qwen3.8-27B, calls in range 25.2 / 18.2 (agent) and 108 / 30.2 (LLM)](../images/ab_tests_dashboard.png)

## Evaluation

[`agents/eval/dataset.jsonl`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/dataset.jsonl)
held 12 card-policy questions for these runs (20 now), each with the facts a correct answer must state.
`run_eval.py` asks the risk agent over A2A (`agent` mode) or route `/v1` with the question's bank document from
`generator/knowledge` as context (`llm` mode) ([`agents/eval/run_eval.py`
L67-L92](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/run_eval.py#L67-L92)).
An answer is correct when it states every expected fact as a whole term and not negated, so "3%" does not match
"1.3%" ([run_eval.py L53-L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/run_eval.py#L53-L56)).
One experiment ran at a time, so the agent sides differed only in model config.

| experiment | side | correct | latency p50 | latency max |
|---|---|---:|---:|---:|
| agent model config | A: global config | 8 / 12 | 7.6 s | 71.7 s |
| agent model config | B: temperature 0.2, max 512 tokens | 7 / 12 | 7.5 s | 69.1 s |
| LLM version | A: Qwen3-8B (llama.cpp) | 12 / 12 | 1.93 s | 3.7 s |
| LLM version | B: Qwen3.8-27B (Groq) | 12 / 12 | 0.47 s | 1.5 s |

The per-question answers are in
[`agents/eval/results/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/agents/eval/results).

## Decisions

| Test | Decision | Reason |
|---|---|---|
| Agent model config | keep A; B at weight 0 | B improved neither accuracy (7 vs 8 of 12) nor latency (both ~7.5 s, set by the GPU) |
| LLM version | stop the canary; A at 100 % | B was as accurate and about 4x faster, but failed on live agent traffic |

Both B variants stay reachable by header. Deleting the `abTests` entry removes `risk-agent-b`. Both agent sides
sometimes answer "the policy could not be checked" without a useful search. The prompt causes this, and the eval gate
now measures it ([novel_eval_gate.md](novel_eval_gate.md)).

The LLM canary failed the coordinator pipeline's smoke test (Jenkins `card-support-coordinator` #18): its last model
call landed on B, and Groq answered `429 ... output tokens per minute (OTPM): Limit 1000, Requested 1619`. Agents send
no `max_tokens`, and the free tier's 1,000 output tokens a minute is less than two agent answers. Stopping the canary
was a weight change to 100 / 0, and B now gets a gateway default of `max_tokens: 512`
([agentgateway.yaml L54-L57](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml#L54-L57)).

## Run it

The evaluation runs in a `python:3.13-slim` container on the `kind` network and reads two keys from `infra/.env`:

| Variable | What it is | Line in `infra/.env` |
|---|---|---|
| `A2A_KEY` | the coordinator's key for the sub-agents | `A2A_KEY_COORDINATOR` |
| `AGW_KEY` | the agents' key for the gateway | `AGW_API_KEY` |

`--mode agent` asks the risk agent over A2A, `--mode llm` asks route `/v1`, and `--variant a|b` pins a side:

```bash
export A2A_KEY=$(grep '^A2A_KEY_COORDINATOR=' infra/.env | cut -d= -f2-) AGW_KEY=$(grep '^AGW_API_KEY=' infra/.env | cut -d= -f2-)
kubectl -n agentgateway-system get svc agentgateway-proxy -o jsonpath='{.spec.ports[0].nodePort}'   # the gateway nodePort
docker run --rm --network kind -e A2A_KEY -e AGW_KEY -e GATEWAY=http://fraud-control-plane:<gateway nodePort> \
  -v "$PWD:/repo" -w /repo python:3.13-slim python agents/eval/run_eval.py --mode agent --variant b
```

Add `--out agents/eval/results/<name>.json` to keep the per-question answers.

## Gotchas

- Groq's edge (Cloudflare) refuses calls with error 1010, because it rejects Python's default User-Agent. The gateway
  sets `User-Agent: agentgateway` on the B backend refs.

## Limits

- The LLM canary can resume only on a paid Groq tier, and only after a decision on sending masked customer text outside
  the bank.
