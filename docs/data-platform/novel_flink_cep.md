# Novel idea: account takeover patterns with Flink CEP (MATCH_RECOGNIZE)

**Status:** done with limits; replay checks on the Flink session cluster (compose profile `stream`); last measured on
the run of 2026-10-24.

This Layer 1 novel idea is about account takeover: someone else resets the customer's banking app password, adds a new
payee and moves money out within minutes. Each event looks normal; only their order is suspicious. One Flink SQL job
finds three takeover patterns with complex event processing (CEP) in `MATCH_RECOGNIZE`, in about 4 s on 300,000
events, against 14 to 26 minutes for the hand-written `ato_sequence.py`. On a held-out window of synthetic data, the
patterns find 791 of 791 `new_device` and 538 of 538 `remote_access` takeovers, and the hand-written job finds 8 and 0
([How the result is judged](#how-the-result-is-judged)).

The EDAI course covered the windows, watermarks and keyed state the hand-written job uses, but not CEP.

Code: [`pipelines/flink/ato_cep.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_cep.py) · [`pipelines/flink/check_ato_cep.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/check_ato_cep.py)

```mermaid
flowchart LR
    k[("Kafka app_events_replay<br/>15% of events arrive late")] --> s["Flink SQL table app_events<br/>watermark 30 s"]
    s --> p1["MATCH_RECOGNIZE<br/>takeover"]
    s --> p2["MATCH_RECOGNIZE<br/>blocked_takeover"]
    s --> p3["MATCH_RECOGNIZE<br/>split_transfers"]
    p1 & p2 & p3 --> a[("Kafka ato_alerts_cep")]
    a --> c["check_ato_cep.py<br/>vs the rule definitions,<br/>the hand-written job and the truth"]
```

## Problem

A takeover shows as a sequence of app events in one session. Since 2024-07-01, Decision 2345/QĐ-NHNN of the State
Bank of Vietnam requires a face scan for a new device, for any transfer of 10M VND (Vietnamese dong) or more, and when
a day's transfers pass 20M VND. Most takeovers now stop at that check. Malware on the victim's own phone skips the
password reset, adds a payee and splits the money into transfers just below 10M.

[`pipelines/flink/ato_sequence.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_sequence.py),
the out-of-order example of [flink_jobs.md](flink_jobs.md#out-of-order-app-events), codes one sequence as a state
machine with its own buffer and timers. On the replays below it flags 10 and 8 of about 1,340 takeover sessions, and
it is slow because every event passes through Python.

`ato_cep.py` is one of the Layer 1 [Flink jobs](flink_jobs.md), in the
[Flink box](../architecture.md#layer-1-the-data-platform-top-band) of the overview and arrows R2 to R4 of the
[system diagram](../architecture.md#numbered-arrows). It reads the app's events; a bank would feed its alerts to a
fraud team's queue.

## The three patterns

Kafka receives 15% of the app's events after the next event of their session
([data_characteristics.md](data_characteristics.md#app_events)). The Flink SQL table therefore reads the topic with a
30 s watermark, above the app's 20 s maximum delay
([ato_cep.py L51](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_cep.py#L51)).
`MATCH_RECOGNIZE` sorts each session by event time, with no hand-written buffer
([ato_cep.py L66-L72](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_cep.py#L66-L72)).
The three patterns run in one statement set, so the job reads Kafka once, and every match is one alert.

Each pattern reads like a regular expression over a session's rows in event time:

| Pattern | Sequence in one session | Takeover it describes |
|---|---|---|
| `takeover` | `password_reset`, `add_payee`, `transfer` within 10 minutes | attacker resets the password on a new phone and empties the account (the hand-written job's rule) |
| `blocked_takeover` | `password_reset`, then a failed `biometric_verify` (new device or amount) within 10 minutes | the same attempt stopped by the face scan; the password is still known |
| `split_transfers` | `add_payee`, then two transfers of 9,000,000 to 9,999,999 VND to that payee within 30 minutes | remote control of the victim's phone, under the 10M check |

`X*?` and `Y*?` let other events sit in between ([`ato_cep.py`
L21-L40](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_cep.py#L21-L40)):

```python
PATTERNS = {
    "takeover": """
        MEASURES R.ts AS first_ts, T.ts AS last_ts, T.payee_id AS payee_id, T.amount_vnd AS amount_vnd
        ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW
        PATTERN (R X*? P Y*? T) WITHIN INTERVAL '10' MINUTE
        DEFINE R AS R.event_type = 'password_reset', P AS P.event_type = 'add_payee', T AS T.event_type = 'transfer'""",
    "blocked_takeover": """
        MEASURES R.ts AS first_ts, V.ts AS last_ts, CAST(NULL AS STRING) AS payee_id, CAST(NULL AS BIGINT) AS amount_vnd
        ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW
        PATTERN (R X*? V) WITHIN INTERVAL '10' MINUTE
        DEFINE R AS R.event_type = 'password_reset',
               V AS V.event_type = 'biometric_verify' AND V.`result` = 'failed' AND V.reason IN ('new_device', 'amount')""",
    "split_transfers": """
        MEASURES A.ts AS first_ts, S2.ts AS last_ts, A.payee_id AS payee_id, S1.amount_vnd + S2.amount_vnd AS amount_vnd
        ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW
        PATTERN (A X*? S1 Y*? S2) WITHIN INTERVAL '30' MINUTE
        DEFINE A AS A.event_type = 'add_payee',
               S1 AS S1.event_type = 'transfer' AND S1.payee_id = A.payee_id AND S1.amount_vnd BETWEEN 9000000 AND 9999999,
               S2 AS S2.event_type = 'transfer' AND S2.payee_id = A.payee_id AND S2.amount_vnd BETWEEN 9000000 AND 9999999""",
}
```

## The run of 2026-10-24, step by step

### 1. A session's events arrive out of order

The run replays 300,000 app events from 2026-03-01 in arrival order. In session `ses_00001a0bd9`, the first transfer
(01:30:25) reached Kafka before the `add_payee` it depends on (01:30:09), so arrival order would miss the takeover.
CEP still matches it:

![Git Bash: the five events of ses_00001a0bd9 read from Kafka in arrival order, the 9,500,000 transfer received before the add_payee, and its split_transfers alert](../images/cep_session.png)

### 2. One job, three pattern operators

One Kafka source feeds the three `Match` operators, which wrote 65, 785 and 538 alerts in 3.5 s:

![Flink UI: job ato_cep finished in 3 s 548 ms; the source app_events feeds three Match operators that sent 65, 785 and 538 records](../images/cep_flink_job.png)

Across runs, CEP took about 4 s and the hand-written job 14 to 26 minutes:

![Flink UI completed jobs: ato_cep 3 to 4 s per run, ato_sequence_event 14 to 26 minutes per run](../images/cep_flink_durations.png)

### 3. Alerts in Kafka

Each alert carries the session, the pattern, the first and last event, and any payee and amount. Kafka
`ato_alerts_cep` held 785 `blocked_takeover`, 538 `split_transfers` and 65 `takeover` alerts:

![Git Bash: 785 blocked_takeover, 538 split_transfers and 65 takeover alerts, and one alert of each pattern](../images/cep_alerts.png)

### 4. Checked against the rule definitions and the truth

[`check_ato_cep.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/check_ato_cep.py)
compares the alerts with the sessions each rule should flag, recomputed independently with pandas
([check_ato_cep.py L26-L48](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/check_ato_cep.py#L26-L48)),
and with the generator's takeover list. On the held-out window (2026-03-01 to 2026-05-03), each pattern flags
exactly the expected sessions; CEP flags 791 of 791 `new_device` and 538 of 538 `remote_access` takeovers, the
hand-written job 8 and 0:

![Git Bash: check_ato_cep.py on 300,000 events from 2026-03-01: each pattern flags exactly the expected sessions; CEP flags 791 of 791 new_device and 538 of 538 remote_access takeovers, the hand-written job 8 and 0](../images/cep_check_holdout.png)

## How the result is judged

The generator that wrote the synthetic data also defines what a takeover looks like, and patterns written by someone
who read it find what it generated. The takeover numbers are therefore not a fraud detection rate.

### The technique works, independent of the data

For every pattern, the CEP alerts are exactly the sessions pandas finds, with 0 missing and 0 extra on both windows,
and `takeover` matches the hand-written job. Arrival order would miss 3 sessions in 10
([flink_jobs.md](flink_jobs.md#out-of-order-app-events)); the SQL operator orders by event time without buffer code.
A new pattern takes five lines of SQL.

### Coverage of the known takeover types, bounded by the data

Finding the takeover types the patterns encode is a coverage check, so the share found is an upper bound. The
patterns were written on a development window (300,000 events from 2024-09-01), where one change widened
`blocked_takeover` to both face-scan checks after it caught 717 of 788 `new_device` takeovers. They were then frozen
and ran once on a window 18 months later. On the development window, each pattern again matched exactly, and CEP
found 788 of 788 and 557 of 557 takeovers:

![Git Bash: check_ato_cep.py on the development window 2024-09-01: the same exact match per pattern, 788 of 788 and 557 of 557 takeovers](../images/cep_check_dev.png)

### The cost: alerts on legitimate sessions

Legitimate sessions come from the generator's own customer behaviour (1% password resets, 10% new payees, lognormal
amounts), not from the patterns, so their alerts are each pattern's cost.

| Window | Pattern | Alerts | Also found by pandas | On takeovers | On other sessions |
|---|---|---:|---:|---:|---:|
| development | `takeover` | 107 | 107 | 10 | 97 |
| | `blocked_takeover` | 779 | 779 | 778 | 1 |
| | `split_transfers` | 557 | 557 | 557 | 0 |
| | hand-written job | 107 | 107 | 10 | 97 |
| held-out | `takeover` | 65 | 65 | 8 | 57 |
| | `blocked_takeover` | 785 | 785 | 783 | 2 |
| | `split_transfers` | 538 | 538 | 538 | 0 |
| | hand-written job | 65 | 65 | 8 | 57 |

| Window | Takeover type | Sessions | Hand-written job | CEP, any pattern |
|---|---|---:|---:|---:|
| development | `new_device` | 788 | 10 | 788 |
| | `remote_access` | 557 | 0 | 557 |
| held-out | `new_device` | 791 | 8 | 791 |
| | `remote_access` | 538 | 0 | 538 |

`blocked_takeover` and `split_transfers` flag almost only takeovers. `takeover` is mostly noise since the face-scan
rule: 57 of its 65 held-out alerts are customers who forgot their password and paid someone new. It stays, at low
priority, as the hand-written job's rule.

## Run it

`check_ato_cep.py` loads a replay into `app_events_replay`, runs both jobs and compares their alerts with a pandas
version of the same rules and with the generator's takeover list:

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile stream up -d --build
python pipelines/flink/check_ato_cep.py --replay-from "2024-09-01 00:00" --limit 300000   # development window
python pipelines/flink/check_ato_cep.py --replay-from "2026-03-01 00:00" --limit 300000   # held-out window
docker exec flink-jobmanager flink run -py /opt/flink/jobs/ato_cep.py                     # the CEP job alone, replay loaded
```

## Limits

- The thresholds are fixed, so three transfers of 6.5M, a 31-minute wait or two payees get past `split_transfers`.
  Unknown takeover types need a model, and the Layer 2 fraud model scores card payments, not app sessions.
- A match stays within one session (`PARTITION BY session_id`). A cross-session pattern, such as one attacker phone
  on many accounts, needs a device partition, a longer window and more state.
- Events later than the 30 s watermark are dropped. A client that buffers for minutes needs a longer watermark, which
  delays every alert as much.
- The numbers come from synthetic data ([How the result is judged](#how-the-result-is-judged)).
