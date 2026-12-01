# Flink jobs

**Status:** done with limits; three jobs always on in the Flink session cluster (compose profile `stream`), upgraded
by Jenkins; last dated measurement: the `rt_features` live run of 2026-10-25.

The Flink jobs are the streaming half of Layer 1 (the data platform): they read card payments (authorizations) and app
events from Kafka as they happen. A fraud model approving a payment in milliseconds needs the card's last 10 minutes
as well as its history up to last night, so three always-on jobs compute realtime card features for Feast and land
every raw payment for bronze. Replay jobs fix four stream problems: late payments from offline POS (point-of-sale)
terminals, where dropped events fell from 483 to 0; duplicates, where overcounted windows fell from 301 to 0;
out-of-order app events, where takeovers caught rose from 70.1% to 100%; and a hot key, one city with most of the
traffic. Two-phase salting cut the hot-key replay from 71.4 s to 50.7 s and kept Kafka lag at 0 at 16,000 events/s.

Code: [`pipelines/flink/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/pipelines/flink) · [`infra/flink/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/flink/Dockerfile) · [`infra/docker-compose.yaml` L319-L361](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L319-L361)

`rt_features.py` running live on 2026-10-25: after 1 min 45 s it had read 18,668 records, and 17,805 had reached the
feature step.

![rt_features live: RUNNING, STREAMING, 18,668 records read after 1 min 45 s, 17,805 reach the feature step, no vertex backpressured](../images/flink_rt_features_live_overview.png)

## Jobs

The jobs are the streaming row of [Layer 1](../architecture.md#layer-1-the-data-platform-top-band) in the overview
and arrows R3 to R5 of the [numbered arrows](../architecture.md#numbered-arrows). They run on a Flink 2.2.1 session
cluster with 1 JobManager and 1 TaskManager of 6 slots (UI http://127.0.0.1:8088). The image adds PyFlink 2.2.1 and
the Kafka connector 5.0.0-2.2
([`infra/flink/Dockerfile` L4-L21](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/flink/Dockerfile#L4-L21)).
Bounded jobs stop at the offset that was latest when they started, so their output can be compared with pandas.

| Job | What it computes, and for whom | Input | Output | Runs |
|---|---|---|---|---|
| `auth_windows.py --mode baseline\|lateness\|dedup` | authorizations per card window despite late events and duplicates | `card_auth_replay` | `auth_counts_<mode>`, late events `auth_late_<mode>` | replay check |
| `rt_features.py` | realtime card features (counts and sums over 10 minutes and 1 hour) for the Scoring API through Feast | `card_auth_replay`; live: `card_authorizations` | `card_features_rt` (feature view `card_auth_realtime`) | replay check; `--live` always on |
| `device_seen.py` | a card's first use of a device, the strongest realtime fraud signal | `card_authorizations` (backfill, or live) | `card_device_seen` (feature view `card_device`) | backfill; `--live` always on |
| `ato_sequence.py --order arrival\|event` | account takeover sequences, with a hand-written state machine | `app_events_replay` | `ato_alerts_<order>` | replay check |
| `ato_cep.py` (Flink SQL, MATCH_RECOGNIZE; [novel_flink_cep.md](novel_flink_cep.md)) | the same takeover patterns as SQL row patterns | `app_events_replay` | `ato_alerts_cep` | replay check |
| `hot_key.py --mode hot\|two_phase [--live]` (parallelism 4) | authorizations per unit when one unit (Ho Chi Minh) is most of the traffic | `card_auth_replay` | `unit_counts_<mode>` | replay check; `--live` at a fixed rate |
| `raw_landing.py` (Flink SQL) | every raw payment as a file, for bronze | `card_authorizations` | `s3://lakehouse/landing/card_authorizations/auth_date=*/` | `--live` always on; backfill by hand (whole topic, or from `--from-ms`) |

## What each optimization changed

Each replay job runs a baseline and a fix. The hot key is a load problem, read in the Flink UI; the others are
correctness problems, checked with pandas.

| Problem | Job | Metric | Before (baseline) | After (fix) |
|---|---|---|---|---|
| Late events: offline POS terminals send 5 to 30 min late | `auth_windows.py` | late events dropped; card windows exact | 483 dropped; 96.08% | `allowed_lateness(30 min)` + side output: 0 dropped; 98.47%; 305 s -> 348 s |
| Duplicates: network retries resend the same `auth_id` | `auth_windows.py` | card windows overcounted; exact | 301 overcounted; 98.47% (`lateness` mode) | dedup on `auth_id` before the window: 0; 100.00% |
| Out-of-order app events within a session | `ato_sequence.py` | account takeovers caught | 461 / 658 (70.1%) in arrival order | 658 / 658 (100%) in event-time order, +30 s per alert |
| Hot key: Ho Chi Minh is 60% of the authorizations | `hot_key.py`, parallelism 4 | replay: job time, busiest subtask, skew, backpressure; live at 16,000 events/s: records/s, lag | 71.4 s; 84%; skew 100%; 88%. Live: about 13,300/s, lag grows | two-phase salting: 50.7 s; 33%; skew 28%; 48%. Live: 16,000/s, lag 0 |

## Late events and duplicates

The producer replays the generated payments and app events into Kafka with the event time as the message timestamp,
as a card network or app would
([`generator/producer.py` L43-L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/generator/producer.py#L43-L56)).
The jobs use `WatermarkStrategy.for_bounded_out_of_orderness(...)` without a timestamp assigner, so the Kafka source
generates the watermarks, Flink's estimate of how far event time has got
([`auth_windows.py` L109-L111](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/auth_windows.py#L109-L111)).

[`pipelines/flink/auth_windows.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/auth_windows.py)
counts authorizations per card per 5-minute tumbling window (fixed windows that do not overlap), with a 5 s
watermark. Each mode adds one fix:

| Mode | Behavior |
|---|---|
| `baseline` | Late events miss their window and go to a side output, where they are counted. Retries count twice. |
| `lateness` | Allowed lateness keeps each window's state 30 minutes past the watermark, so the window fires on time and again for each late event. |
| `dedup` | A flag per `auth_id`, kept 1 hour, passes only the first copy before any count ([`auth_windows.py` L43-L56](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/auth_windows.py#L43-L56)). |

The job switches modes in
[`auth_windows.py` L118-L131](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/auth_windows.py#L118-L131):

```python
events = env.from_source(source, wm, f"kafka {TOPIC}").map(parse, output_type=EVENT)
if mode == "dedup":
    events = events.key_by(lambda e: e[0], key_type=Types.STRING()).process(FirstSeen(), output_type=EVENT)

# Untyped (pickled) tag: a TUPLE-typed tag fails to pickle in PyFlink 2.2 (nested Java type info).
late = OutputTag("late")
windows = events.key_by(lambda e: e[1], key_type=Types.STRING()).window(TumblingEventTimeWindows.of(WINDOW))
if mode != "baseline":
    windows = windows.allowed_lateness(LATENESS.to_milliseconds())
counts = windows.side_output_late_data(late).aggregate(Count(), ToJson(), accumulator_type=Types.LONG(),
                                                       output_type=Types.STRING())
counts.sink_to(sink(f"auth_counts_{mode}")).name("counts")
(counts.get_side_output(late).map(lambda e: json.dumps({"auth_id": e[0], "card_id": e[1], "auth_ts": e[3]}), output_type=Types.STRING())
 .sink_to(sink(f"auth_late_{mode}")).name("late events"))
```

The replay has 20,000 authorizations from 2026-06-01, with 301 network-retry duplicates and 485 events 5 to 30
minutes late.

| Mode | What it adds | Late events dropped | Card windows exact | Overcounted | Undercounted |
|---|---|---:|---:|---:|---:|
| `baseline` | watermark 5 s | 483 (to side output) | 96.08% | 295 | 477 |
| `lateness` | `allowed_lateness(30 min)` + side output | 0 | 98.47% | 301 | 0 |
| `dedup` | keyed state on `auth_id`, kept 1 h (state TTL, time to live) | 0 | 100.00% | 0 | 0 |

Allowed lateness costs time, 348 s against 305 s for the baseline, because each window keeps its state 30 minutes
longer and fires again per late event. The `dedup` job reads 20,000 events, keeps 19,699 after dedup and emits 19,696
windows:

![auth_windows dedup job: 20,000 events in, 19,699 after dedup, 19,696 windows](../images/flink_auth_windows_dedup.png)

### In the Flink UI: late events before and after

The window vertex's Metrics tab counts the events that arrived after the watermark closed their window. Flink shows
metrics only while a job runs, so the screenshots stop short of the 20,000 events. Before, `baseline` shows 443 late
events after 18,726 events:

![auth_windows baseline, Metrics tab of the window vertex: late_events__Writer.numRecordsIn = 443 after 18,726 events](../images/flink_auth_windows_baseline_late.png)

After, `lateness` shows 0 after 19,334 events, as late events now update their windows:

![auth_windows lateness, Metrics tab of the window vertex: late_events__Writer.numRecordsIn = 0 after 19,334 events](../images/flink_auth_windows_lateness_late.png)

### What it took to see the late events in a replay

Three replay effects hid the late events at first. Live traffic has none of them, because partitions advance with the
wall clock.

- PyFlink 2.2 ignores a Python `TimestampAssigner`, so windows used the Kafka send time. The fix makes the event
  time the Kafka timestamp.
- The default 200 ms watermark interval spans hours of event time in a replay, and 1,000-event Python bundles let
  the source run ahead. The fix is a 10 ms interval and a bundle size of 1
  ([`auth_windows.py` L98-L103](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/auth_windows.py#L98-L103)).
- The watermark is the minimum over the 6 Kafka partitions, read at very different speeds. Watermark alignment
  fixes this in production but fails on a bounded source
  (`IllegalStateException: No current assignment for partition card_authorizations-5`), so the demo replays a topic
  with 1 partition at parallelism 1.

## Realtime features

[`pipelines/flink/rt_features.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/rt_features.py)
emits one feature row per authorization on arrival, over the card's earlier authorizations: `auth_count_10m`,
`amount_sum_1h`, `distinct_merchants_1h`, `distinct_units_1h`. It is a `KeyedProcessFunction` per card that holds the
last 90 minutes in state
([`rt_features.py` L64-L91](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/rt_features.py#L64-L91)),
because a window reports only when it closes. Duplicates are dropped first, and locations map to the 34 units (the
provinces after the reorganization) through a 63-row mapping. Push jobs copy the output of `rt_features.py` and
`device_seen.py` into the Feast online and offline stores ([feature_store.md](../ml-platform/feature_store.md)).

The replay has 100,000 authorizations from 2025-03-01, before the reorganization, so 20% of location strings are old
province names.

| Feature | Rows equal to the pandas recomputation |
|---|---:|
| `auth_count_10m`, `amount_sum_1h`, `distinct_merchants_1h`, `distinct_units_1h` | 100.00% each |

| Authorizations whose card was in 2 or more places within the hour | Count |
|---|---:|
| by raw location name | 122 |
| by unit (what the job emits as `distinct_units_1h`) | 14 |

Of the 122, 108 would be false "impossible travel" alerts caused only by old and new names of the same place.

### Live: the job stays RUNNING

In the platform, `rt_features.py --live` resumes from the committed offsets of group `rt_features` and runs until
cancelled. Like the other two always-on jobs, it checkpoints every 10 s and commits its Kafka offsets with each
checkpoint, so a restart resumes where it stopped; its checkpoints go to `s3://lakehouse/flink/checkpoints`
([`rt_features.py` L108-L113](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/rt_features.py#L108-L113)).
For the screenshots (2026-10-25), it read the replay topic at 200 events/s; by 1 min 45 s, 9 checkpoints had
completed:

![Checkpoints tab of the running job: 9 completed, the latest 2.01 MB at s3://lakehouse/flink/checkpoints](../images/flink_rt_features_live_checkpoints.png)

The group's lag stayed around one checkpoint interval of events (2,405):

![Git Bash: three feature rows just written to card_features_rt, and group rt_features with lag 2,405 on card_auth_replay and 0 on card_authorizations](../images/rt_features_live_term.png)

## Out-of-order app events

[`pipelines/flink/ato_sequence.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_sequence.py)
looks for the `new_device` account takeover pattern: `password_reset`, `add_payee`, then `transfer` within 10 minutes
in one session. 15% of app events reach Kafka 1 to 20 s late, after the session's next event.

| Order | How events reach the state machine |
|---|---|
| `arrival` | a state machine per session ([`ato_sequence.py` L53-L65](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_sequence.py#L53-L65)), fed in arrival order |
| `event` | events wait in keyed state until the watermark (30 s behind the newest event) passes their `event_ts`, then reach the same state machine in event-time order ([`ato_sequence.py` L67-L80](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/ato_sequence.py#L67-L80)) |

The replay has 150,000 app events from 2024-03-01, before the biometric rule
([data_characteristics.md](data_characteristics.md)). It holds 771 sessions with the full pattern, 658 of them
`new_device` account takeovers (ATO).

| Order | Alerts | Pattern sessions caught | ATO caught |
|---|---:|---:|---:|
| arrival | 578 | 557 / 771 (72.2%) | 461 / 658 (70.1%) |
| event time | 795 | 771 / 771 (100%) | 658 / 658 (100%) |

Reordering costs 30 s per alert. The extra alerts come from a rule difference: the pandas truth query takes the
session's first `add_payee` and `transfer`, and the state machine takes the first ones after the `password_reset`.
The Flink SQL version of this job is one of Layer 1's two novel ideas ([novel_flink_cep.md](novel_flink_cep.md)).

## Hot key

[`pipelines/flink/hot_key.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/hot_key.py)
counts authorizations per unit per day (payment volume by province) with parallelism 4. Ho Chi Minh is 60% of all
authorizations, so `key_by(unit)` sends 60% of the stream to one subtask. The fix salts the key: a suffix spreads one
unit's records over several subtasks, and a second window adds the partial counts
([`hot_key.py` L119-L131](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/hot_key.py#L119-L131)):

```python
if mode == "hot":
    windows = auths.key_by(lambda a: a[1], key_type=Types.STRING())
else:
    # The salt is the number in auth_id ("auth_" + 12 hex digits, hence int(a[0][5:], 16)) modulo salts. It comes
    # from auth_id, so a retry lands in the same partial count as its original.
    windows = auths.key_by(lambda a: f"{a[1]}#{int(a[0][5:], 16) % salts}" if hot is None or a[1] in hot else a[1],
                           key_type=Types.STRING())
partials = (windows.window(TumblingEventTimeWindows.of(WINDOW)).side_output_late_data(late)
            .aggregate(Count(), Partial(), accumulator_type=Types.LONG(), output_type=PARTIAL).name("count per key"))
counts = partials
if mode == "two_phase":
    counts = (partials.key_by(lambda p: p[0], key_type=Types.STRING()).window(TumblingEventTimeWindows.of(WINDOW))
              .reduce(lambda a, b: (a[0], a[1], a[2] + b[2]), output_type=PARTIAL).name("add partial counts"))
```

Ho Chi Minh's key gets a salt from `auth_id` (`Ho Chi Minh#0` .. `#7`), so each subtask counts a share per day, and
`key_by(unit)` then adds the at most 8 partial counts of a unit-day: 5,165 records reach phase 2 instead of
1,000,000. The check runs both modes, then `two_phase` with every unit salted:

```bash
python pipelines/flink/check_hot_key.py --replay-from "2025-01-01 00:00" --limit 1000000                  # hot + two_phase
python pipelines/flink/check_hot_key.py --replay-from "2025-01-01 00:00" --limit 1000000 --no-replay --modes two_phase --salt-all
```

The replay has 1,000,000 authorizations from 2025-01-01. Every mode matches pandas on 4,283 of 4,283 unit-days.

| Mode | Job time | Records into the counting subtasks | Busiest subtask |
|---|---:|---|---|
| `hot`: `key_by(unit)` | 71.4 s | 97,976 / 842,368 / 32,823 / 26,833 | 84% of records, busy 100%; the others 69-84% idle |
| `two_phase`, 8 salts on Ho Chi Minh only | 50.7 s | 247,514 / 318,138 / 107,782 / 326,566 | 33% of records; three subtasks busy 94-100% |
| `two_phase`, 8 salts on every unit (`--salt-all`) | 112.5 s | 192,699 / 176,333 / 149,634 / 481,334 | 48%, and slower than no fix |

Salt only hot keys: salting all 34 units made the job slower (112.5 s), because in PyFlink each new (key, window)
pair costs a state entry and a timer, and a small unit pays that 8 times for few records. With every unit salted, 4,
8 and 16 salts took 102 s, 111 s and 135 s.

### Flink UI before and after

The Flink UI shows, per vertex while each job runs:

| Vertex (parallelism) | Flink UI metric | `hot` (before) | `two_phase` (after) |
|---|---|---:|---:|
| Kafka source (1) | backpressured (max) | 100% | 100% |
| `to unit`, map before `key_by` (4) | backpressured (max) | 88% | 48% |
| | busy (max) | 24% | 51% |
| `count per key` (4) | busy (max) | 99% | 99% |
| | data skew | 100% | 28% |
| `add partial counts` (4, two-phase only) | busy (max) / data skew | none | 34% / 33% |

In `hot`, the operator before the counting vertex is backpressured 88%, waiting on the one hot subtask. Two-phase cuts
that wait, so the job finishes in 50.7 s instead of 71.4 s. Before, in `hot`, upstream is backpressured 88-100%:

![hot: the counting vertex busy 99% with data skew 100%; upstream backpressured 88-100%](../images/flink_hot_key_hot.png)

![Data Skew tab: 100% on the counting vertex](../images/flink_hot_key_skew.png)

After, `two_phase` has data skew 28% and upstream backpressure 48%:

![two_phase: data skew 28%, upstream backpressure 48%](../images/flink_hot_key_two_phase.png)

### At a fixed input rate (live mode)

A replay cannot show whether a job keeps up, because the source reads a backlog and is backpressured in both modes.
`--live` makes the job unbounded
([`hot_key.py` L108-L111](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/hot_key.py#L108-L111)),
and the producer sends a fixed 16,000 events/s, more than `hot` can process:

```bash
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/hot_key.py --mode hot --live      # then --mode two_phase
python generator/producer.py --replay-from "2025-01-01 00:00" --limit 2000000 --speed 16000 --target card_auth_replay
```

Screenshots are from 75 to 95 s after the producer started:

| At 16,000 events/s | `hot` (before) | `two_phase` (after) |
|---|---:|---:|
| Records/s through the job (60 s average) | about 13,300 | 16,000 |
| Records read by the source, job running about 82 s | 681,325 | 944,783 |
| Kafka lag of the source (`pendingRecords`) | rises in steps to about 100,000 | 0 |
| Source backpressured (max) | 98% | 1% |
| `to unit` BackPressure tab | HIGH (30-68% per subtask) | OK (0% on all four) |
| `count per key` busy (max) / data skew | 100% / 100% | 71% / 29% |

With `hot`, the lag grows, so per-unit counts arrive later and later; two-phase keeps up. Above about 19,700
records/s, its replay rate, two-phase falls behind too; the next step is more parallelism or a Flink SQL aggregation
in the JVM.

Before, `hot`:

![hot, live at 16,000 events/s: pendingRecords of the Kafka source rising to about 100,000](../images/flink_hot_key_live_hot_lag.png)

![hot: BackPressure tab of to unit, status HIGH, subtasks backpressured 30-68%](../images/flink_hot_key_live_hot_backpressure.png)

![hot: job RUNNING, source backpressured 98%, counting vertex busy 100% with data skew 100%](../images/flink_hot_key_live_hot_overview.png)

After, `two_phase`:

![two_phase, live at 16,000 events/s: pendingRecords of the Kafka source flat at 0](../images/flink_hot_key_live_two_phase_lag.png)

![two_phase: BackPressure tab of to unit, status OK, 0% on all four subtasks](../images/flink_hot_key_live_two_phase_backpressure.png)

![two_phase: job RUNNING, source backpressured 1%, counting vertex busy 71% with data skew 29%](../images/flink_hot_key_live_two_phase_overview.png)

## Raw events to bronze

Flink SQL in
[`pipelines/flink/raw_landing.py` L40-L70](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/raw_landing.py#L40-L70)
copies `card_authorizations` unchanged, duplicates and late events included, to
`s3://lakehouse/landing/card_authorizations/auth_date=YYYY-MM-DD/` as JSON lines (Flink's Parquet writer needs the
Hadoop client jars; Spark writes Delta in the next step). The sink commits each part file with the next checkpoint,
so no reader sees a half-written file. Without `--live` it is a backfill that stops at the end of the topic; run one
only while the live job is stopped, or both land the same messages.

DP1 ([spark_jobs.md](spark_jobs.md)) loads them nightly: `ingest_bronze.py --part landing` appends the committed files
to `bronze.raw_card_authorizations` with a Spark file stream
([`pipelines/spark/ingest_bronze.py` L113-L117](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/spark/ingest_bronze.py#L113-L117))
whose checkpoint remembers the loaded files, so a re-run loads nothing twice.

| Step | Result |
|---|---|
| `raw_landing.py` (backfill) on the 50,000-event topic | 8 `auth_date` partitions, 14.8 MB, 5 s |
| `ingest_bronze.py --part landing` | `bronze.raw_card_authorizations`: 50,000 rows (52 s) |
| same command again | still 50,000 rows |

## Releases (CI/CD)

On every change under `pipelines/flink/`, the Jenkins job `flink-jobs`
([`pipelines/flink/Jenkinsfile`](../../pipelines/flink/Jenkinsfile)) lints the jobs. When an always-on job's code
changes and the job runs live, Jenkins copies the commit's job files into both Flink containers at
`/tmp/release/<sha>/`, stops the job with a savepoint in `s3://lakehouse/flink/savepoints` and submits the new code
from it, named `<job> <sha>` through `--release <sha>`. It waits up to 3 minutes for the new job to run, restore the
savepoint and complete a checkpoint. If the new job does not get there in time, or the build fails, Jenkins
resubmits the old code from the same savepoint, so the state survives.

A version that adds or removes an operator cannot restore the savepoint ([Limits](#limits)) and needs a restart by
hand, as does a `ROLLBACK FAILED`. Cancel the job (`flink list`, then `flink cancel <job id>`) and submit the release,
adding `-s <savepoint>` before `-py` to keep a savepoint's state:

```bash
docker exec flink-jobmanager flink run -d -py /tmp/release/<sha>/<job>.py --topic card_authorizations --live --release <sha>
```

## Run it

From the repo root, with the source data generated (the checks read its Parquet files):

```bash
docker compose -f infra/docker-compose.yaml --profile core --profile stream up -d --build
python pipelines/flink/check_windows.py --replay-from "2026-06-01 00:00" --limit 20000     # late events + duplicates
python pipelines/flink/check_features.py --replay-from "2025-03-01 00:00" --limit 100000   # realtime features
python pipelines/flink/check_ato.py --replay-from "2024-03-01 00:00" --limit 150000        # out-of-order sessions
python pipelines/flink/check_ato_cep.py --replay-from "2026-03-01 00:00" --limit 300000    # takeover patterns, Flink CEP
python pipelines/flink/check_hot_key.py --replay-from "2025-01-01 00:00" --limit 1000000   # hot key, parallelism 4

# the three always-on jobs, unbounded (-d returns once the job is submitted)
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/rt_features.py --topic card_authorizations --live
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/device_seen.py --topic card_authorizations --live
docker exec flink-jobmanager flink run -d -py /opt/flink/jobs/raw_landing.py --topic card_authorizations --live
```

Each `check_*.py` replays a fixed slice of the stream, runs the job bounded and compares its output with pandas.
With the live jobs running, cancel `raw_landing` before `check_hot_key.py`, which needs more slots than are free
([Gotchas](#gotchas)).

## Gotchas

- Kafka deletes 2024-2026 messages as soon as a segment rolls: their event-time timestamps are older than the
  default 7 days of retention. Fix: create topics with `retention.ms=-1`, as
  [`infra/init_infra.py` L35-L38](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/init_infra.py#L35-L38)
  and the check scripts do.
- A side-output tag typed as a tuple fails to pickle in PyFlink 2.2. Fix: leave the late-event tag untyped
  ([`auth_windows.py` L122-L123](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/auth_windows.py#L122-L123)).
- In PyFlink 2.2, windows and state TTL take `Time`, but watermarks take `Duration`. Fix: give each constant the type
  its API takes
  ([`auth_windows.py` L37-L39](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/flink/auth_windows.py#L37-L39)).
- A job waits for slots, then fails with `NoResourceAvailableException`: the three live jobs hold 3 of the 6 slots,
  and `check_hot_key.py` and `hot_key.py --live` need 4. Fix: cancel `raw_landing`, then restart it with its
  release, losing nothing:
  `flink run -d -py /tmp/release/<sha>/raw_landing.py --topic card_authorizations --live --release <sha>`.
- A live job restored from a savepoint fails while catching up with `OutOfMemoryError: Direct buffer memory`: the
  Kafka fetchers of the three always-on jobs need more than the 128 MB framework off-heap. Fix: set
  `taskmanager.memory.task.off-heap.size: 256m`
  ([`infra/docker-compose.yaml` L338-L340](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L338-L340)).

## Limits

- The operators have no explicit uid (the ID Flink uses to match savepoint state), so a change inside a function
  restores, but adding or removing an operator does not ([Releases](#releases-cicd)).
- The replays read a topic with 1 partition at parallelism 1, because watermark alignment fails on a bounded source
  ([What it took to see the late events in a replay](#what-it-took-to-see-the-late-events-in-a-replay)).
- `auth_windows.py` runs its Python operators with a bundle size of 1, so its busy and backpressure numbers measure
  correctness only.
