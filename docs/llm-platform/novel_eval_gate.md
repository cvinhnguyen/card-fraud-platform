# Novel idea: an evaluation gate in the agents' CD (Langfuse experiments)

**Status:** done; runs in the Jenkins job `card-support-data-agents` after every deploy; last measured in build #45
(accuracy 0.95).

A large language model (LLM) agent can pass every test, deploy cleanly and still get worse. The data agents' pipeline
therefore asks the risk agent it just deployed 20 fixed questions with known facts, twice, rolls the release back
below a mean accuracy of 0.6 and records each run as a Langfuse experiment. Prompt v1 runs scored 0.58 to 0.83 and v2
runs 0.85 to 1.00, except build #37. The gate rolled back build #20 (0.58, LLM canary on) and build #37 (0.45, a
tool-layer fault).

This project is coursework for the EDAI course, which did not cover evaluation-driven deployment of LLM agents: offline
evals that gate each release in continuous delivery (CD). The course used Langfuse only for tracing and prompt
management; this gate also uses Langfuse datasets and experiments.

Code: [`agents/eval/langfuse_gate.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/langfuse_gate.py) ·
[`agents/Jenkinsfile.data-agents`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents) ·
[`agents/eval/dataset.jsonl`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/dataset.jsonl) ·
[`agents/eval/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/Dockerfile)

```mermaid
flowchart LR
    lf["Langfuse prompt<br/>card-support/risk-agent<br/>label production"] -->|"1. pipeline pulls it"| j["Jenkins<br/>card-support-data-agents"]
    j -->|"2"| d["helm upgrade --atomic"] -->|"3"| s["A2A smoke test"] -->|"4"| g["eval gate<br/>agents/eval/langfuse_gate.py"]
    g -->|"5. 20 questions, twice, over A2A<br/>through the gateway"| ra["risk-agent"]
    g -->|"6. experiment + scores"| ex["Langfuse dataset<br/>card-support/risk-agent"]
    g -->|"7. accuracy < 0.6"| rb["helm rollback + build fails"]
```

## Problem

A deploy used to pass when the pods were Ready and each agent answered one smoke question, without reading the answer.
Prompt v1 let the risk agent answer "the policy could not be checked", and it did so without searching, for example on
"How long is an OTP (one-time password) valid?". The deploy still went green.

## Prompt versions in Langfuse

Label `production` in Langfuse marks the version of the prompt `card-support/risk-agent` that the pipeline deploys.
Every prompt change makes a new version. Version 2 changed the one rule that let answers give up without a search:

![Langfuse prompt card-support/risk-agent: version 2 labelled production and latest, its commit message, version 1 from the repo file](../images/eval_prompt_versions.png)

## Deploy, smoke test and gate

The gate is the stage "Eval gate (Langfuse experiment)" of the data agents' Jenkins pipeline
([cicd.md](../operations/cicd.md#data-agents)), arrow C6 on the
[Layer 3 diagram](../architecture.md#system-diagram-layer-3).
[`agents/Jenkinsfile.data-agents`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents)
pulls the production prompts, validates the chart, deploys with `helm upgrade --atomic`
([L59-L68](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L59-L68)),
asks each agent one question
([L69-L91](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L69-L91))
and runs the eval gate. The gate runs in the image `fraud/agent-eval:ci` on the `kind` network. It asks the risk agent
over A2A (agent-to-agent) through the gateway as the coordinator does ([agents.md](agents.md)) and writes its results
to Langfuse Cloud. The stage view shows the deploys of 2026-10-24:

![Jenkins stage view of card-support-data-agents: #40 green through the eval gate, #39 aborted, #37 failed at the eval gate, #35 green, timer runs with nothing to deploy](../images/cicd_card-support-data-agents.png)

## Eval dataset

[`agents/eval/dataset.jsonl`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/dataset.jsonl)
has 20 card-policy questions, each with the facts a correct answer must state. The gate upserts them into the
Langfuse dataset `card-support/risk-agent` by item id
([`agents/eval/langfuse_gate.py`
L35-L41](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/langfuse_gate.py#L35-L41)).
The A/B evaluations use the same questions and scoring ([ab_testing.md](ab_testing.md)).

![Langfuse dataset card-support/risk-agent: each item is a question with the expected facts and the document it comes from](../images/eval_dataset.png)

## Experiment and accuracy score

`langfuse_gate.py` runs `dataset.run_experiment` (Langfuse Python SDK 5.0.3). Each answer scores `accuracy` 1 when it
states every expected fact, and the run averages the scores
([langfuse_gate.py L43-L52](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/eval/langfuse_gate.py#L43-L52)):

```python
def task(*, item, **kwargs):
    return ask_agent(gw, args.agent, item.input["question"], args.variant)

def accuracy(*, output, expected_output, **kwargs):
    ok = bool(output) and correct(output, expected_output["expect"])
    return Evaluation(name="accuracy", value=1.0 if ok else 0.0, comment=None if ok else "expected fact missing")

def average(*, item_results, **kwargs):
    values = [e.value for r in item_results for e in r.evaluations if e.name == "accuracy"]
    return Evaluation(name="avg_accuracy", value=sum(values) / len(values) if values else 0.0)
```

The stage runs the experiment twice and passes at a mean of at least `EVAL_MIN_ACCURACY = 0.6`
([Jenkinsfile.data-agents L20](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L20)).
Build #32 passed with a mean of 0.93 and started the coordinator pipeline:

![Jenkins console of card-support-data-agents #32: run 2/2 accuracy 0.95, accuracy 0.93 over 2 runs of 20 questions (gate 0.60): pass, then the coordinator pipeline is scheduled](../images/eval_console_pass.png)

## Experiments side by side

Prompt v1 runs scored 0.58 to 0.83 and v2 runs 0.85 to 1.00, except build #37 (0.20 and 0.70), which ran while the
fraud-score server was unreachable. #40 was back at 0.90 and 0.95:

![Langfuse experiments of the dataset: one row per run with its accuracy; the chart dips at build #37 (0.20 and 0.70) and is back at 0.90 and 0.95 with #40](../images/eval_experiments.png)

Langfuse compares runs item by item:

![Langfuse experiment comparison: per question, the accuracy of run 2/2 and run 1/2 of build #32](../images/eval_run_compare.png)

In build #20, the questions answered without a search scored 0 ([Problem](#problem)):

![Langfuse experiment comparison: build #20 (0.58) against the hand run (0.83), questions answered without a search score 0](../images/eval_run20.png)

## Rollback

Below 0.6 the stage fails the build, and the failure handler runs `helm rollback` of release
`card-support-data-agents` to the previous revision
([Jenkinsfile.data-agents L120-L129](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L120-L129)).
The coordinator pipeline then does not run
([L116-L119](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/Jenkinsfile.data-agents#L116-L119)).

![Jenkins console of card-support-data-agents #20: accuracy 0.58 (gate 0.60): FAIL, helm rollback card-support-data-agents, Rollback was a success](../images/eval_console_fail.png)

The release history:

| Revision | What |
|---|---|
| 5 | rollback of #20 (no longer listed; Helm keeps 10 revisions) |
| 9 | "Rollback to 7": build #27, eval cut off by a Jenkins restart |
| 11 | made by hand, in local time (Jenkins uses UTC) |
| 15 | "Rollback to 13": build #37, accuracy 0.45 |
| 16, 17 | the deploys of #39 and #40 |

![helm history card-support-data-agents: revision 9 Rollback to 7 and revision 15 Rollback to 13, both from the eval gate, then revisions 16 and 17](../images/eval_helm_history.png)

## Proof

| Jenkins build | prompt deployed | questions | accuracy | gate (0.6) |
|---|---|---|---:|---|
| by hand | v1 (baseline) | 12, once | 0.83 | pass |
| #20 | v1, LLM canary on Groq | 12, once | 0.58 | fail |
| #21 | v1, canary stopped | 12, once | 0.67 | pass |
| #23 | v2 | 12, once | 0.92 | pass |
| #27 | v2, Jenkins restarted | 20, twice | none | fail closed |
| #29 | v2 | 20, twice | 0.93 | pass |
| #32 | v2, three MCP servers | 20, twice | 0.93 | pass |
| #35 | v2, MCP build #13 | 20, twice | 0.97 | pass |
| #37 | v2, MCP build #16 | 20, twice | 0.45 | fail |
| #40 | v2, by hand after #39's PC crash | 20, twice | 0.93 | pass |
| #45 | v2, commit `e148f37` | 20, twice | 0.95 | pass |

- #20 caught a problem the gate was not written for: the LLM A/B canary under the deploy
  ([A/B testing](ab_testing.md)) failed a quarter of the answers.
- #37 caught a tool-layer fault: for 28 s no fraud-score pod was Ready ([agents.md](agents.md#gotchas)).
- #32 and #35 lost no quality after the move to three MCP servers ([agents.md](agents.md#the-three-mcp-servers)).

### Why two runs of 20 questions

The agent samples at temperature 0.8, so a run of 12 questions moved by one or two answers between runs (v1: 0.67 and
0.83). With the bar one question below 0.67, an agent right 70 % of the time would fail 28 % of runs by chance
(binomial). With 40 answers that chance drops to 6 %, without lowering the bar that caught build #20.

## Run it

The pipeline runs the gate after every deploy. To run it by hand:

```bash
docker build -q -t fraud/agent-eval:ci agents/eval
docker run --rm --network kind -e LANGFUSE_HOST -e LANGFUSE_PUBLIC_KEY -e LANGFUSE_SECRET_KEY -e A2A_KEY \
  -e GATEWAY=http://fraud-control-plane:<gateway nodePort> fraud/agent-eval:ci langfuse_gate.py --agent risk-agent \
  --run-name "<run name>" --min-accuracy 0.6 --repeats 2      # exit 1 below the bar
```

## Gotchas

- A build fails with no accuracy, or stops in the eval gate: a Jenkins restart or a PC crash cut the eval off. The
  gate fails closed, so build #27 rolled back. Rerun the deploy by hand, as #40 did after #39.

## Limits

- The gate cannot tell a worse prompt from a broken platform. Either way the release goes back, as in build #37.
- The gate makes each deploy slower: two passes of 20 questions take 4 min 45 s to 8 min 23 s, as all conversations
  share the one GPU.
