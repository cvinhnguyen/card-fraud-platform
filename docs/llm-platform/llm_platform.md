# LLM inference platform and agent gateway

**Status:** done with limits; llama.cpp on the Windows host's GPU, agentgateway and llm-d in the kind cluster; last
measured on the 2026-11-13 streaming check.

The card support agents use a large language model (LLM), Qwen3-8B, served by llama.cpp on the host's GTX 1070. Every
agent reaches the model through one gateway. It checks who calls, limits how much so a runaway agent loop cannot
starve the one GPU, and masks card numbers, emails, phone numbers and citizen IDs (PII, personal data). In the live
test a phone number and a test card number reached the model masked, and of 160 requests sent at once 138 answered
and 22 hit the rate limit.

Code: [`infra/k8s/llm-platform.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-platform.sh) ·
[`infra/k8s/agentgateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml) ·
[`infra/k8s/llm-d-router.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-d-router.yaml)

```mermaid
flowchart LR
    a["kagent agents<br/>ModelConfig default-model-config"] -->|"POST /v1/chat/completions<br/>model qwen3-8b, agents' key"| g["agentgateway<br/>route llm + policy"]
    g -->|"prompt (PII masked)"| p["llm-d router<br/>InferencePool qwen3-8b<br/>endpoint picker"]
    p -->|"prompt"| b["model server pod<br/>(bridge, holds the model key)"]
    b -->|"prompt"| l["llama.cpp on the host GPU<br/>Qwen3-8B Q4_K_M"]
```

The gateway, the llm-d router and the model server pods run in kind namespace `agentgateway-system`, the agents in
namespace `kagent`, and llama.cpp as a process on the Windows host. Only the agents call the chat model
([agents.md](agents.md)). In the Layer 3 picture this path is arrows A15 and A16
([architecture.md](../architecture.md#layer-3-the-llm-and-agent-platform-left-panel),
[numbered arrows](../architecture.md#numbered-arrows-layer-3)).

## The model server (custom model)

| | Chat | Embeddings |
|---|---|---|
| Model | Qwen3-8B, Q4_K_M GGUF | Qwen3-Embedding-0.6B, Q8_0 GGUF |
| Server | llama.cpp b11755 (CUDA 12.4), `127.0.0.1:8085` | llama.cpp, `127.0.0.1:8086` |
| Hardware | GTX 1070, 8 GB, all layers on the GPU | CPU |
| Used by | the agents, through the gateway | the [RAG pipeline](rag_pipeline.md) (retrieval-augmented generation) and the policy-rag MCP (Model Context Protocol) server's search |

The GTX 1070 is a Pascal card (compute capability 6.1) that vLLM and llm-d's model server images do not support, so
llama.cpp runs on the Windows host. The benchmark that chose the chat flags measured 28.8 to 42.1 tokens/s with
speculative decoding ([llm_benchmark.md](llm_benchmark.md)).

## llm-d: InferencePool and endpoint picker

The cluster sees the model through an InferencePool (Gateway API Inference Extension 1.6.2), installed with the llm-d
router chart 0.9.0. The pool selects pods labelled `app=qwen3-8b`, here a single pod, and its endpoint picker (EPP)
chooses one per request. It uses two scorers that need no vLLM metrics
([llm-d-router.yaml L11-L27](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-d-router.yaml#L11-L27)):

```yaml
# The default scorers read vLLM's queue and KV-cache metrics, which llama.cpp does not publish. These two need
# none: the picker's own count of in-flight requests per endpoint, and the prompt prefixes it has routed before.
pluginsConfigFile: llama-cpp.yaml
pluginsCustomConfig:
  llama-cpp.yaml: |
    apiVersion: llm-d.ai/v1alpha1
    kind: EndpointPickerConfig
    plugins:
    - type: active-request-scorer
    - type: prefix-cache-scorer
    schedulingProfiles:
    - name: default
      plugins:
      - pluginRef: active-request-scorer
        weight: 2
      - pluginRef: prefix-cache-scorer
        weight: 3
```

The pool's pods are small nginx bridges to llama.cpp
([`infra/k8s/agentgateway.yaml`
L146-L173](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml#L146-L173)).
A bridge adds the model key and is Ready only while llama.cpp's `/health` answers 200, so the picker skips it while the
model loads.

## agentgateway: one entry point for LLM, MCP and A2A

agentgateway 1.6.0 runs one Gateway, `agentgateway-proxy`, with routes for model calls, MCP tool calls and A2A
(agent-to-agent) calls. The MCP and A2A routes are described in [agents.md](agents.md#mcp-gateway), and the A/B test
of the `llm` route in [ab_testing.md](ab_testing.md).

| Route | Path | Backend | Defined in |
|---|---|---|---|
| `llm` | `/v1` | AgentgatewayBackend `qwen3-8b` (InferencePool) and `qwen3-8-27b-groq` (A/B version B, weight 0) | [`infra/k8s/agentgateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml) |
| `card-data-mcp`, `fraud-score-mcp`, `policy-rag-mcp` | `/mcp/card-data`, `/mcp/fraud-score`, `/mcp/policy-rag` | the three MCP servers | [`services/card_support_mcp/chart/templates/gateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/chart/templates/gateway.yaml) |
| `<release>-internal`, `a2a-coordinator` | `/`, `/a2a/coordinator` | the agents | [`agents/chart/templates/a2a-gateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/a2a-gateway.yaml) |

Two keys guard the path to the model:

| Key | Held by | Checked by | Why |
|---|---|---|---|
| the agents' gateway key | the agents (Secret `agentgateway-key`) | agentgateway | known callers only, each with its own limits |
| the model server's key (`LLM_API_KEY`) | the bridge pods, policy-rag and the RAG pipeline ([Limits](#limits)) | llama.cpp | nothing reaches the model past the gateway |

### LLM route policy

The LLM route has one AgentgatewayPolicy, because several policies on one route overwrite each other
([Gotchas](#gotchas)).

| Setting | Value | Why |
|---|---|---|
| `apiKeyAuthentication: Strict` | key hashes in the ConfigMap `agentgateway-api-keys` | only key holders spend GPU time |
| `authorization` | user id `agents` only | the other keys are for their own routes |
| `rateLimit` | 120 requests a minute (burst 20) and 60,000 tokens a minute | a runaway agent loop must not starve the one GPU |
| `promptGuard` request and response, `Mask` | built-in CreditCard, Email and PhoneNumber, plus Vietnamese citizen ID and mobile regexes | masking keeps the chat going |
| `promptGuard` `streaming: Enabled`, a second response guard with `Reject` | the same patterns | Mask cannot stop a streamed answer, so Reject ends it |

[`infra/k8s/secrets.sh`
L87-L93](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/secrets.sh#L87-L93)
writes the key hashes from Vault into that ConfigMap. The policy, from
[`infra/k8s/agentgateway.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/agentgateway.yaml):

```yaml
# Security and policy of the LLM route: who may call (API key), how much (tokens and requests), and no PII to or
# from the model (masked, not rejected: a support chat should go on with the number hidden; a streamed answer
# cannot be masked, so one with PII is stopped).
apiVersion: agentgateway.dev/v1alpha1
kind: AgentgatewayPolicy
metadata:
  name: llm
  namespace: agentgateway-system
spec:
  targetRefs: [{group: gateway.networking.k8s.io, kind: HTTPRoute, name: llm}]
  traffic:
    apiKeyAuthentication:
      mode: Strict
      configMapSelector: {matchLabels: {agentgateway.dev/apikey: "true"}}
    authorization:   # only the agents' key: the support app's, coordinator's and MCP keys are for their own routes
      action: Allow
      policy:
        matchExpressions: ['apiKey.user_id == "agents"']
    rateLimit:
      local:
        - {requests: 120, unit: Minutes, burst: 20}
        - {tokens: 60000, unit: Minutes}
  backend:
    ai:
      promptGuard:
        streaming: Enabled   # without it the response guards skip streamed answers ("stream": true) altogether
        request:
          - regex: &pii
              action: Mask
              builtins: [CreditCard, Email, PhoneNumber]
              matches:
                - "\\b0\\d{11}\\b"                       # Vietnamese citizen ID (CCCD): 12 digits, province code first
                - "(?:\\+84|\\b0)[35789]\\d{8}\\b"      # Vietnamese mobile number
        response:
          - regex: *pii   # a buffered answer is masked
          # A streamed answer cannot be masked: its bytes are already on the way, and Mask lets them through. This
          # guard ends the stream with an error instead; in a buffered answer it only sees the masked text.
          - regex: {<<: *pii, action: Reject}
```

### The policy, tested

The tests sent `POST /v1/chat/completions` with model `qwen3-8b` through a port-forward:

- No key and an unknown key get 401.
- A phone number and a test card number in the prompt reach the model as `<masked>` and `<CREDIT_CARD>`.
- Of 160 requests at once, 138 answered and 22 got 429 from the rate limit.

![The LLM route's policy, live: no key and a wrong key get 401, the agents' key gets an answer, a phone and a card number are masked, of 160 requests at once 138 answer and 22 hit the rate limit (429)](../images/llm_gateway_policy.png)

Streaming was checked on 2026-11-13 on version B (`x-llm-variant: b`, Groq), because the local model cannot run next
to the kind cluster on the one host. The phone number and the email were spelled in words, so only a response guard
could catch them:

| Answer | Before `streaming: Enabled` and the Reject guard | After |
|---|---|---|
| with PII, buffered | `<masked>; <EMAIL_ADDRESS>` | `<masked>; <EMAIL_ADDRESS>` |
| with PII, streamed | the number and the email in clear | stream ended: `guardrail_blocked` |
| without PII, streamed | passes | passes |

## Global model config for the agents

kagent creates the ModelConfig `default-model-config` from Helm values in
[`infra/k8s/llm-platform.sh`
L47-L50](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/llm-platform.sh#L47-L50):

```sh
--set providers.default=openAI \
--set providers.openAI.model=qwen3-8b \
--set providers.openAI.apiKeySecretRef=agentgateway-key --set providers.openAI.apiKeySecretKey=key \
--set providers.openAI.config.baseUrl=http://agentgateway-proxy.agentgateway-system.svc.cluster.local/v1 \
```

The agents' chart writes `modelConfig: default-model-config` into every Agent
([`agents/chart/values.yaml`
L9](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/values.yaml#L9)), so one change
switches the model, gateway or key for all agents. The agents' NetworkPolicy allows connections only to the gateway,
the kagent controller, DNS and Jaeger, never to llama.cpp, the llm-d pool or Groq
([`agents/chart/templates/networkpolicy.yaml`
L24-L39](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/chart/templates/networkpolicy.yaml#L24-L39)).

## Run it

Start the model servers on the host first, then install the platform into the kind cluster after `infra/k8s/up.sh`.

### Start the model servers

You need llama.cpp b11755 (Windows, CUDA 12.4 build) and the two GGUF files. In PowerShell, pass the key from
`infra/.env` to the child processes only:

```powershell
$env:LLAMA_API_KEY = ((Get-Content infra\.env | Where-Object { $_ -like 'LLM_API_KEY=*' })).Substring(12)
Start-Process <llama.cpp>\llama-server.exe -WindowStyle Hidden -ArgumentList '-m <models>\Qwen3-8B-Q4_K_M.gguf --alias qwen3-8b --host 127.0.0.1 --port 8085 -ngl 99 -fa on -c 16384 -np 2 -ctk q8_0 -ctv q8_0 -cram 1024 --spec-type ngram-simple --spec-ngram-simple-size-n 3 --spec-ngram-simple-size-m 8 --reasoning off --metrics --load-mode none'
Start-Process <llama.cpp>\llama-server.exe -WindowStyle Hidden -ArgumentList '-m <models>\Qwen3-Embedding-0.6B-Q8_0.gguf --alias qwen3-embedding-0.6b --host 127.0.0.1 --port 8086 -ngl 0 --embedding --pooling last -c 2048 --metrics'
$env:LLAMA_API_KEY = $null
```

| Flag | Effect |
|---|---|
| `-c 16384 -np 2` | two slots of 8,192 tokens |
| `-ctk/-ctv q8_0` | halves the KV cache |
| `-cram 1024` | caps the host prompt cache at 1 GiB |
| `--spec-type ngram-simple` | drafts tokens from the prompt itself |
| `--reasoning off` | skips Qwen3's thinking block |
| `--load-mode none` | reads the model without keeping it mapped |

The chat model loads in about 80 s.

### Install the platform

```bash
sh infra/k8s/llm-platform.sh   # Gateway API + Inference Extension CRDs, agentgateway, llm-d router, kagent, KEDA, ...
```

The platform after the install:

![Git Bash: the InferencePool and its pods, the gateway backends, the global ModelConfig of the agents, and the model llama.cpp serves](../images/llm_platform.png)

## Gotchas

- Under a burst some LLM calls get 504, because the bridge pod waits at most 60 s for a free llama.cpp connection. For
  real bursts, set the limit of 120 a minute closer to what two slots serve.
- After a reboot every LLM call fails until llama.cpp's `/health` answers, since the bridge is Ready only then. Start
  llama.cpp before the agents get traffic.
- A second policy on the LLM route silently replaces the first, because agentgateway applies one policy per target.
  Keep the key check, limits and PII guard in one object.

## Limits

- One GPU on one host serves every agent. When llama.cpp is down every agent call fails, since Groq (version B) is at
  weight 0 and reachable only by header. Layer 2 has a rule fallback for a missing model; Layer 3 has none.
- policy-rag and the RAG pipeline call the embedding server on the host directly, outside the gateway's key check,
  limits and metrics.
- A false positive of the PII guard ends a streamed answer, where a buffered answer only has the match masked.

Coursework rubric: A3, C3 to C5, A7.
