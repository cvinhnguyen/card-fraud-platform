# Tests

**Status:** done; runs in the `test` stage of each service's image in Jenkins; last measured on 2026-11-26.

A bug in the Scoring API declines good customers or lets fraud through, and a bug in an MCP (Model Context Protocol)
server feeds the agents wrong data. These tests guard Layer 2's two APIs (the Scoring API and the Drift API) and
Layer 3's three MCP servers. They use fakes, equivalence partitioning and boundary values, property-based tests,
mutation testing and locust load tests. Both APIs have 100% coverage, the MCP servers' tests killed 243 of 245
mutants, and the Scoring API held 34.5 req/s at a p95 of 50 ms with 0 failures.

Code: [`services/scoring_api/tests/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/scoring_api/tests) ·
[`services/drift_api/tests/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/drift_api/tests) ·
[`services/card_support_mcp/tests/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/card_support_mcp/tests)

## Layer 2: the Scoring API and the Drift API

The Scoring API ([serving.md](../ml-platform/serving.md)) and the Drift API ([drift.md](../ml-platform/drift.md)) run
their tests, the coverage gate and the mutation test in the Jenkins jobs `fraud-scoring-api` and `fraud-drift-api`,
before every image build ([cicd.md](cicd.md#pipelines)). The `test` stage of each image
([`services/scoring_api/Dockerfile`
L7-L14](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/Dockerfile#L7-L14))
runs `pytest` with the gate `--cov-fail-under=90`
([`services/scoring_api/pytest.ini`
L4](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/pytest.ini#L4)).

| Service | Tests | Coverage | Measured |
|---|---:|---:|---|
| Scoring API | 97 | 100% | 2026-11-13 |
| Scoring API | 115 | 100% | Jenkins `fraud-scoring-api` #2, 2026-11-21 |
| Drift API | 57 | 100% | 2026-11-13; again in Jenkins `fraud-drift-api` #1, 2026-11-21 |

Coverage reports from earlier runs, 100% of 205 statements (Scoring API) and of 157 (Drift API):

![Scoring API coverage report: 100%, 205 statements](../images/coverage_scoring_api.png)

![Drift API coverage report: 100%, 157 statements](../images/coverage_drift_api.png)

### Fakes over mocks

The scorer gets fakes that share the real clients' small interfaces; each fake can be told to fail or hang, so no
test needs a real Redis, KServe or Kafka
([`services/scoring_api/tests/conftest.py`
L17-L75](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/tests/conftest.py#L17-L75)).
The real clients are tested against recorded HTTP (respx) and a patched Kafka producer
([`services/scoring_api/tests/test_clients.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/tests/test_clients.py)).

### Equivalence partitioning and boundary values

Parametrized tests check that similar inputs behave alike and that the edges, such as a score exactly on a threshold,
are right. They live in
[`services/scoring_api/tests/test_policy.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/tests/test_policy.py),
[`services/scoring_api/tests/test_schemas.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/tests/test_schemas.py)
and the Drift API's
[`services/drift_api/tests/test_api.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/drift_api/tests/test_api.py)
and
[`services/drift_api/tests/test_psi.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/drift_api/tests/test_psi.py):

| Input | Partitions / boundaries tested |
|---|---|
| score vs thresholds | 0 and 1, inside each partition, just below / at / just above `t_low` and `t_high` |
| threshold config | `t_low > t_high`, < 0, > 1 rejected; `(0,0)`, `(0,1)`, `(1,1)`, equal thresholds accepted |
| amount (fallback) | 1, inside, just below / at / above the 2,000,000 VND limit, and 10 bn, the largest valid amount |
| request schema | amount -1 / 0 / 1 / 10 bn / 10 bn + 1, currency, channel, id lengths 0 / 1 / 64 / 65, device absent / 64 / 65 |
| inference event | `ce-type` request / response / unknown (400) / missing (422); a GET call's event (accepted, not counted); malformed bodies (400) |
| PSI level | 0.1 and 0.25 exactly and either side |

### Property-based tests (hypothesis)

These rules hold for any input, and hypothesis generates the cases
([`services/scoring_api/tests/test_properties.py`
L30-L54](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/tests/test_properties.py#L30-L54)
for the Scoring API, [`services/drift_api/tests/test_api.py`
L144-L152](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/drift_api/tests/test_api.py#L144-L152)
for the drift report):

- idempotency: the same input gives the same score or drift report twice;
- monotonicity: a higher score never gives a milder decision;
- totality: every request gets a decision, whichever dependency fails.

### Mutation testing (mutmut 3.8)

Mutation testing covers the code the rubric asks for: `policy.py` and `scorer.py` of the Scoring API, and `psi.py`
and `store.py` of the Drift API
([`services/scoring_api/setup.cfg`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/setup.cfg),
[`services/drift_api/setup.cfg`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/drift_api/setup.cfg)).
mutmut flips operators and constants (`>=` to `>`) and reruns the tests; a surviving mutant marks code that no test
checks. Jenkins fails the build below 80% killed.

| Service | First run (2026-10-20) | Survivors | After the fixes (2026-10-20) | Rerun on 2026-11-13 |
|---|---|---|---|---|
| Drift API | 104 / 116 killed | 12 | 106 / 106 | 99 / 99 |
| Scoring API | 88 / 108 killed | 20 | 106 / 106 | 106 / 106 |

The first run's survivors were:

- real gaps, which now have tests, such as an exact PSI value: a 50/50 reference against an 80/20 live split gives
  0.416;
- dead code, now deleted;
- equivalent mutants, now marked `# pragma: no mutate`, such as `pipeline(transaction=False)` to `True`.

Jenkins build #2 of `fraud-scoring-api` (2026-11-21) killed 165 of 179 mutants.

### Load test (locust)

[`services/scoring_api/locustfile.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/locustfile.py)
plays the authorization switch on the compose network and measures how many requests per second the API takes before
latency or errors climb. The run on 2026-10-19 used 5,000 real card ids from the live period, so Redis lookups hit:

| Run | Users | Requests | Throughput | p50 / p95 / p99 | HTTP failures | Fallback decisions |
|---|---:|---:|---:|---:|---:|---:|
| SLA, service-level agreement ([`locust_report.html`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_report.html)) | 3 | 4,109 | 34.5 req/s | 31 / 50 / 77 ms | 0 | 9 (0.2%) |
| Overload ([`locust_overload.html`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_overload.html)) | 20 | 3,463 | 58.0 req/s | 290 / 410 / 490 ms | 0 | 641 (18%) |

The SLA run stays within one worker's capacity (~45 req/s, [serving.md](../ml-platform/serving.md)) and meets the
design's p99 < 100 ms. Under overload the API never errors: requests past their 200 ms budget get the fallback rule.
More load needs replicas; a bigger budget does not add capacity. Right after the overload, 100 serial requests had a
21 ms median and 0% fallback
([serving.md](../ml-platform/serving.md#capacity-and-a-bug-the-first-load-found)).

![Locust SLA report: 4,109 requests, 0 failures, 34.5 req/s, p50 31 ms, p99 77 ms](../images/locust_sla.png)

## Layer 3: the card support MCP servers

[`services/card_support_mcp/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/services/card_support_mcp)
is one code base for the three MCP servers the agents call
([agents.md](../llm-platform/agents.md#the-three-mcp-servers)): card-data (a card's data and policy chunks by id),
fraud-score (the model's verdict on a payment) and policy-rag (the policy search). Jenkins job `card-support-mcp` runs
the tests ([cicd.md](cicd.md#mcp-servers)); this is arrow C3 in the
[architecture](../architecture.md#numbered-arrows-layer-3).

| Service | Tests | Coverage |
|---|---:|---:|
| Card support MCP servers (one code base) | 120 on 2026-11-26 | 98.33% |

Build #16 (2026-10-24) passed 118 tests at 98.31% coverage against the 90% gate
([`services/card_support_mcp/Jenkinsfile`
L32-L39](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile#L32-L39)):

![Jenkins console of card-support-mcp: 118 passed, total coverage 98.31% against the 90% gate](../images/test_mcp_jenkins_tests.png)

The uncovered lines are the constructors that open the real Feast repos
([`services/card_support_mcp/app/clients.py`
L29-L32](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/clients.py#L29-L32)),
which the pipeline's smoke test covers.

### Fixtures and mocks

[`services/card_support_mcp/tests/conftest.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/tests/conftest.py)
fakes the four adapters (feature store, knowledge base, embedder, Scoring API), and each fake can be told to fail.
`make_client` builds one server's real FastAPI app with its own Prometheus registry, so tests never share counters.
[`services/card_support_mcp/tests/test_api.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/tests/test_api.py)
checks that each server exposes only its own tools and routes, that it answers 200, 404 for an unknown id, 422 for a
malformed one and 503 when a dependency fails, and that `/readyz` fails only for the server's own dependencies.
[`services/card_support_mcp/tests/test_clients.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/tests/test_clients.py)
tests the real adapters against respx mocks and a stand-in Feast store.

### Equivalence partitioning and boundary values

`pytest.mark.parametrize` tables in
[`services/card_support_mcp/tests/test_logic.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/tests/test_logic.py)
(the tool rules) and
[`services/card_support_mcp/tests/test_schemas.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/tests/test_schemas.py)
(input validation) cover these cases:

| Input | Partitions / boundaries tested |
|---|---|
| age of the last real-time count | no timestamp; 0, 90 s; 600 / 601 s (10-minute window); 3600 / 3601 s (1-hour window); -120 s (counts as age 0) |
| `rank` k | 0 and -1 rejected; 1, 2, 3 and 4 with 3 candidates |
| cosine | same direction, orthogonal, opposite, zero vector, different lengths; ties ordered by id |
| `amount_vnd` | -1 and 0 rejected; 1 and 10,000,000,000 accepted; 10,000,000,001 rejected |
| currency, channel | `USD` accepted; `usd`, `US`, `USDT` rejected; `pos`, `atm` accepted, `wire` rejected |
| `card_id` | empty rejected, 64 characters accepted, 65 rejected, `card 1; drop` rejected |
| search question, k | length 2 rejected, 3 and 500 accepted, 501 rejected; k 0 rejected, 1 and 10 accepted, 11 rejected |
| `chunk_id` | `card_terms#4.2`, `faq#3`, `fee_schedule#10` accepted; malformed ids and a 41-character document name rejected |

### Property-based tests (hypothesis + crosshair)

[`services/card_support_mcp/tests/test_properties.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/tests/test_properties.py)
states rules for any input:

- idempotency: the same candidates rank the same twice;
- ranking ignores the order candidates arrive in;
- the ranking is best first, never longer than k, with scores within [-1, 1];
- a real-time count is the stored value or 0, for any age up to a day either side of now.

The rule that a younger timestamp is never less fresh runs on hypothesis's crosshair backend
([`services/card_support_mcp/tests/test_properties.py`
L52-L54](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/tests/test_properties.py#L52-L54)).
Crosshair solves for the branches of `realtime_now`, so the window edges at 600 and 3,600 seconds are hit on purpose.

### Mutation testing (mutmut 3.8)

The Jenkins stage "Mutation test"
([`services/card_support_mcp/Jenkinsfile`
L40-L50](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile#L40-L50))
fails the build below 80% killed.
[`services/card_support_mcp/setup.cfg`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/setup.cfg)
limits mutation to the tool rules in `app/logic.py` and `app/service.py`. Builds #16 and #21 (2026-11-21) both killed
243 of 245 mutants (99.2%). The two survivors are equivalent: neither changes what the tools return.

![Jenkins console of card-support-mcp: mutation score 243 / 245 killed, the two survivors, and the 80% check](../images/test_mcp_jenkins_mutation.png)

### Load test (locust)

The rubric's load test targets the card-data server, with locust in the kind namespace `card-support`.
[`services/card_support_mcp/locustfile.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/locustfile.py)
plays an agent working a chat: card lookups and chunk reads over REST, plus the same lookup over MCP to show the MCP
layer's cost. The run on 2026-10-24 used 10 users for 2 minutes
([`locust_card_data_mcp.html`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_card_data_mcp.html)).

| Request | Requests | Median | p95 | p99 |
|---|---:|---:|---:|---:|
| `GET /v1/cards/{id}` | 3,089 | 5 ms | 20 ms | 33 ms |
| `GET /v1/chunks/{id}` | 1,533 | 5 ms | 21 ms | 35 ms |
| MCP `get_card_data` | 1,619 | 25 ms | 47 ms | 79 ms |
| All | 6,241 | 7 ms | 36 ms | 59 ms |

The run reached 52.3 requests per second with 0 failures. The JSON-RPC layer of MCP adds about 20 ms to a lookup:

![locust report in Chrome: 6,241 requests, 0 failures, 52.26 requests per second, response time percentiles](../images/locust_card_data_sla.png)

The agent load test sends one customer chat per A2A (agent-to-agent) `message/send` to the coordinator
([agents.md](../llm-platform/agents.md)) through agentgateway
([`agents/locustfile.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/agents/locustfile.py)):

| Run | Users | Duration | Conversations | Failures | Report |
|---|---:|---|---:|---:|---|
| A2A load | 6 | 4 min 51 s | 37 (34 s median, 85 s p95) | 0 | [`locust_agents_a2a.html`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_agents_a2a.html) |
| KEDA scaling | 6 | 3 min 41 s | 31 | 0 | [`locust_agents_scaling.html`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/docs/images/locust_agents_scaling.html) |

A conversation takes tens of seconds because the sub-agents make their own LLM calls, all on one GPU.

## Run it

From the repo root:

```bash
# Layer 2: pytest + coverage gate (pytest.ini) in the image's test stage
docker build --target test -t fraud/scoring-api:test services/scoring_api
docker run --rm fraud/scoring-api:test
docker build --target test -t fraud/drift-api:test services/drift_api
docker run --rm fraud/drift-api:test
# Layer 2: mutation test (shown for the Drift API)
docker run --rm -w /app fraud/drift-api:test sh -c "mutmut run --max-children 2 && mutmut results"
# Layer 3: the card support MCP servers
docker build --target test -t card-support-mcp:test services/card_support_mcp
docker run --rm card-support-mcp:test                      # pytest + coverage gate (pytest.ini)
docker run --rm card-support-mcp:test sh -c "mutmut run >/dev/null 2>&1; mutmut results --all true"
```

The Scoring API load test runs locust on the compose network. `<repo>` is the repo's absolute path and `<cards.txt>`
is a file of card ids, one per line:

```bash
docker run --rm --network fraud_default -e CARDS_FILE=/w/cards.txt -v <repo>/services/scoring_api/locustfile.py:/w/locustfile.py \
    -v <cards.txt>:/w/cards.txt -v <repo>/docs/images:/out locustio/locust:2.31.8 -f /w/locustfile.py \
    --host http://scoring-api:8000 --headless -u 3 -r 3 -t 2m --html /out/locust_report.html
```

## Gotchas

- The Scoring API's `/metrics` answered 200 with no body: `import feast` sets `PROMETHEUS_MULTIPROC_DIR`, so
  `Instrumentator.expose()` served an empty directory. The endpoint now renders the app's registry itself
  ([`services/scoring_api/app/main.py`
  L52-L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/app/main.py#L52-L56)),
  and `test_metrics_survive_feast_multiprocess_env` ([`services/scoring_api/tests/test_api.py`
  L53-L57](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/tests/test_api.py#L53-L57))
  pins it.
- The coverage gate of `pytest.ini` fails the mutmut run, because mutmut tests a trampolined copy of the code.
  `setup.cfg` empties `addopts` for that run
  ([`services/scoring_api/setup.cfg`
  L12-L15](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/scoring_api/setup.cfg#L12-L15)):

  ```ini
  # the coverage gate belongs to the normal run: mutmut runs a trampolined copy of the code
  pytest_add_cli_args =
      -o
      addopts=
  ```

## Limits

- The fakes stand in for Redis, KServe and Kafka, so a bug that only a real client triggers passes every test, as
  the empty `/metrics` in [Gotchas](#gotchas) did.
