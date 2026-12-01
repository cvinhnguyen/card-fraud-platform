# LLM model server benchmark

**Status:** done; llama.cpp on the host's GTX 1070, with the load generator in a container on the `kind` network; last
measured in runs e1 to e3 and the speculative decoding run.

Every agent answer waits for the large language model (LLM), so its speed sets how long a support worker waits and how
many conversations run at once. The benchmark loads llama.cpp (build b11755) the way the agents do, serving Qwen3-8B
Q4_K_M on the host's GTX 1070, an 8 GB Pascal GPU that vLLM does not support. Capacity peaks at about 0.3 requests/s.
The platform now runs the configuration that holds that speed without memory growth, plus speculative decoding, which
raises decode speed by 46 %.

Code: [`infra/benchmark/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/benchmark)

## Setup and workload

The model server is the last hop of every agent call in Layer 3, after route `/v1` and the llm-d router
([architecture.md](../architecture.md#system-diagram-layer-3), arrow A16; [llm_platform.md](llm_platform.md)). Its
input is the agents' prompts: a long system prompt per agent, then a question. inference-perf replays that shape from
the Docker container `fraud/inference-perf:0.7.0` on the `kind` network, against llama.cpp as a host process (`:8085`).
Each run starts on a fresh llama-server and records throughput, time to first token (TTFT), time per output token
(TPOT), latency, prefix-cache share and memory.

| Part | Setting |
|---|---|
| Load generator | [`inference-perf`](https://github.com/kubernetes-sigs/inference-perf) 0.7.0, from PyPI ([`infra/benchmark/Dockerfile` L3-L6](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/benchmark/Dockerfile#L3-L6)) |
| Workload | 3 groups, one per agent: a shared 1,500-token system prompt, a 100-token question, 150 output tokens |
| Where the sizes come from | real agent traffic: 79 % prefix-cache hits, longest prompt 1.8k tokens |
| Load | closed loop, 1, 2 and 4 requests in flight |
| Memory | a host sampler, one row every 5 s to `results/<run>/memory.csv` |
| Prefix-cache share | llama.cpp's `cached_tokens` over prompt tokens |
| Server state | a fresh llama-server per run |
| Target | straight to llama.cpp ([Limits](#limits)) |

The workload config
([`infra/benchmark/agentic.yaml`
L17-L31](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/benchmark/agentic.yaml#L17-L31)):

```yaml
data:
  type: shared_prefix
  shared_prefix:
    num_groups: 3
    num_prompts_per_group: 16
    system_prompt_len: 1500
    question_len: 100
    output_len: 150
load:
  type: concurrent
  stages:
    - {concurrency_level: 1, num_requests: 12}
    - {concurrency_level: 2, num_requests: 16}
    - {concurrency_level: 4, num_requests: 24}
  request_timeout: 300
```

## Slots and prompt cache

Every run uses `-ngl 99 --reasoning off --load-mode none -fa on -c 16384 -ctk q8_0 -ctv q8_0`. The benchmark compares
three configurations:

| run | flags | what it tests |
|---|---|---|
| e1-baseline | `-np 2` | the configuration the platform ran with |
| e2-slots4 | `-np 4 -kvu` | 4 slots on one unified KV (key-value) cache buffer |
| e3-cram1g | `-np 2 -cram 1024` | the host-RAM prompt cache capped at 1 GiB (default 8 GiB) |

p50 is the median, and p90 is the value that 90 % of the requests stay under.

| run | in flight | req/s | output tok/s | TTFT p50 (s) | TTFT p90 (s) | TPOT p50 (ms) | latency p50 (s) | latency p90 (s) | prompt cached | failures |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| e1-baseline | 1 | 0.16 | 23.3 | 0.39 | 3.35 | 36 | 5.7 | 8.7 | 70 % | 0 |
| e1-baseline | 2 | 0.30 | 44.6 | 0.68 | 0.74 | 41 | 6.7 | 6.8 | 94 % | 0 |
| e1-baseline | 4 | 0.30 | 45.1 | 7.27 | 7.39 | 41 | 13.3 | 13.4 | 95 % | 0 |
| e2-slots4 | 1 | 0.15 | 22.5 | 0.42 | 3.36 | 38 | 6.0 | 8.7 | 70 % | 0 |
| e2-slots4 | 2 | 0.20 | 30.0 | 1.56 | 5.89 | 49 | 9.0 | 13.3 | 76 % | 0 |
| e2-slots4 | 4 | 0.24 | 36.2 | 5.38 | 8.55 | 68 | 15.4 | 23.3 | 78 % | 0 |
| e3-cram1g | 1 | 0.16 | 23.3 | 0.36 | 3.36 | 36 | 5.7 | 8.7 | 70 % | 0 |
| e3-cram1g | 2 | 0.30 | 44.6 | 0.66 | 0.75 | 41 | 6.7 | 6.8 | 95 % | 0 |
| e3-cram1g | 4 | 0.29 | 44.2 | 7.48 | 7.57 | 41 | 13.6 | 13.6 | 94 % | 0 |

![Output tokens/s per requests in flight (45.1 for e1 and 36.2 for e2 at four), median TTFT (7.3 s for e1 at four), and llama-server memory during each run (e1 climbs from 0.75 to 2.5 GB, e3 levels off at about 1.5 GB)](../images/llm_benchmark.png)

- Capacity peaks at about 0.3 requests/s (18 agent LLM calls a minute). Two requests in flight double throughput to
  45 tokens/s, as the GPU decodes both in one batch. At four, two requests wait for a slot and TTFT grows to 7.3 s.
- Prefix caching keeps TTFT at 0.4-0.7 s after each agent's first call.
- 4 slots is slower (e2), at 36.2 tokens/s with four in flight: more prefix-cache misses, and a batch of 4 raises TPOT
  from 41 to 68 ms.
- The default host prompt cache (e1) grew memory from 0.75 to 2.5 GB in four minutes, toward 8 GiB on a 16 GB
  machine, though the three prefixes need only about 0.4 GB.
- The platform keeps `-cram 1024` (e3) ([llm_platform.md](llm_platform.md#start-the-model-servers)): same speed as
  e1, and memory levels off at about 1.5 GB.

## Speculative decoding (n-grams from the prompt)

Agent answers quote the bank documents in their context. llama.cpp's n-gram drafter proposes tokens copied from the
prompt, and the model checks the draft in one forward pass, with no draft model and no extra VRAM.

[`infra/benchmark/spec_decoding.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/benchmark/spec_decoding.py)
sends the 20 eval questions (`agents/eval/dataset.jsonl`) with their bank documents straight to llama.cpp, in 2 seeded
passes at temperature 0.8. It scores the answers with `correct` from the [eval gate](novel_eval_gate.md)
([`agents/eval/run_eval.py`
L53](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/run_eval.py#L53)) and records the
decode speed and the drafted and accepted tokens of every answer ([`infra/benchmark/spec_decoding.py`
L43-L50](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/benchmark/spec_decoding.py#L43-L50)).

| llama-server flags (on top of e3) | decode tok/s | drafted | accepted | correct |
|---|---:|---:|---:|---:|
| none (e3) | 28.8 | 0 | 0 | 40 / 40 |
| `--spec-type ngram-mod` (defaults, tuned for code) | 29.7 | 448 | 19 % | 40 / 40 |
| `--spec-type ngram-simple`, lookup 4, draft 16 | 39.9 | 1,894 | 33 % | 40 / 40 |
| `--spec-type ngram-simple --spec-ngram-simple-size-n 3 --spec-ngram-simple-size-m 8` (kept) | 42.1 (+46 %) | 1,526 | 44 % | 40 / 40 |

The platform's start command uses the last row. A whole agent turn gains less (p50 5.25 s to 4.88 s), because it is
mostly prefill and tool-call JSON, which the drafter does not predict.

## Agent autoscaling

KEDA adds agent replicas (2 to 4 per agent) under load, but all replicas share this one model server, so the ceiling
stays at the capacity measured above. Faster answers need a second model server in the InferencePool.

## Run it

You need llama.cpp on the host (`:8085`) and, for the `gateway` target, the kind cluster with the Layer 3 platform:

```bash
docker build -t fraud/inference-perf:0.7.0 infra/benchmark
sh infra/benchmark/run.sh e3-cram1g direct        # or: gateway (through agentgateway + llm-d, needs the cluster)
python infra/benchmark/summarize.py               # the results table above
python infra/benchmark/plot.py                    # docs/images/llm_benchmark.png
LLM_URL=http://127.0.0.1:8085 LLM_API_KEY=... python infra/benchmark/spec_decoding.py <name>   # -> infra/benchmark/results/spec-<name>.json
```

`<name>` names the run, and `...` is `LLM_API_KEY` from `infra/.env`. Each run's reports go to
`infra/benchmark/results/<run>/`. `run.sh` deletes the config copy that holds the key right after it copies the
reports out
([`infra/benchmark/run.sh`
L23-L29](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/benchmark/run.sh#L23-L29)).

## Gotchas

- Windows crashed under load (bugcheck 0x154, a memory-manager fault). The runs above had the RAM's D.O.C.P profile
  off and the kind cluster and compose services stopped.
- inference-perf talks to llama.cpp through its `vllm` server type, the OpenAI-compatible client that sends `api_key`
  as a bearer token
  ([`infra/benchmark/agentic.yaml`
  L9-L14](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/benchmark/agentic.yaml#L9-L14)).

## Limits

- The runs cover one model server, so the llm-d router has no choice to make. Its prefix-aware and load-aware routing
  pay off only with two or more model servers; here it adds one hop and no speed.
