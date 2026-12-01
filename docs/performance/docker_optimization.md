# Docker image optimization

**Status:** done for the four Layer 1 images; built by Docker Compose in profiles `batch`, `stream` and `orch`; last
listed on 2026-10-21, after Layer 2 and 3 grew Airflow past the table's 6.50 GB.

Layer 1 (the [data platform](../architecture.md#layer-1-the-data-platform-top-band)) builds four images from
`infra/*/Dockerfile`, for Spark, Flink, Airflow and Hive Metastore. A smaller image pulls and starts faster and uses
less of the Docker VM's disk. Multi-stage builds cut the layer size of Flink by 23% and of Airflow by 17%. A new Spark
image bakes in the jars that every `spark-submit` used to download, which cost time and failed whenever the network
did.

Code: [`infra/flink/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/flink/Dockerfile) · [`infra/airflow/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile) · [`infra/spark/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/spark/Dockerfile) · [`infra/hive/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/hive/Dockerfile)

![Git Bash: docker images lists fraud/airflow 7.58GB, fraud/spark 3.46GB, fraud/flink 2.22GB and fraud/hive-metastore 1.55GB; docker history of fraud/flink:2.2.1 shows the 434MB venv copy, the 37.6MB apt layer and the 10.7MB Kafka connector](../images/docker_images_sizes.png)

## Sizes

Each size is the sum of the image's layers in `docker history`, because Docker Desktop reports a `docker images` size
that is neither the content size nor the download size.

| Image | Layers before | Layers after | Change | `docker images` before -> after |
|---|---:|---:|---:|---|
| `fraud/flink:2.2.1` | 1.80 GB | 1.38 GB | -23% | 2.95 -> 2.22 GB |
| `fraud/airflow:2.10.5` | 5.39 GB | 4.50 GB | -17% (-29% without the lakehouse jars) | 7.66 -> 6.50 GB |
| `fraud/spark:4.1.3` (new; was `apache/spark` + jars downloaded per run) | 1.35 GB | 2.06 GB | +0.71 GB of jars, once | 2.15 -> 3.46 GB |

Airflow now copies Spark from `fraud/spark`, with about 0.65 GB of lakehouse jars. The screenshot above, of
2026-10-21, shows Airflow at 7.58 GB because Layer 2 and Layer 3 later added a Feast venv and the Docker provider
([`infra/airflow/Dockerfile` L23-L27](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile#L23-L27)).
It also shows Hive Metastore at 1.55 GB, and Flink's build layers: the 434 MB venv, 37.6 MB of apt packages and the
10.7 MB Kafka connector.

## The four images

Compose builds `fraud/spark` and `fraud/hive-metastore` in profile `batch`, `fraud/flink` in `stream` and
`fraud/airflow` in `orch`. [Spark jobs](../data-platform/spark_jobs.md), [Flink jobs](../data-platform/flink_jobs.md)
and [Airflow](../data-platform/airflow.md) describe what runs on them. Other containers run unchanged official images.

| Image | Built from | Why it exists |
|---|---|---|
| `fraud/spark:4.1.3` | `apache/spark:4.1.3-scala2.13-java17-python3-ubuntu` | Spark with the lakehouse jars baked in, added for the 100 GB run ([scale_100g.md](scale_100g.md)) |
| `fraud/flink:2.2.1` | `flink:2.2.1-scala_2.12-java17` | PyFlink 2.2.1 + Kafka connector |
| `fraud/airflow:2.10.5` | `apache/airflow:2.10.5-python3.10` | Spark client, Great Expectations (GE), dbt, the DataHub plugin and CLI |
| `fraud/hive-metastore:3.1.3` | `apache/hive:3.1.3` | Postgres driver 42.7.14 for SCRAM authentication (the Postgres 16 default) plus S3A jars; 3 small layers, nothing to trim |

## Flink: multi-stage build, duplicate jars linked

Before, one `RUN` installed Python and PyFlink into the system Python as an 893 MB layer, much of it unused at run
time:

| Part | Size | Needed at run time? |
|---|---:|---|
| `pyflink/lib`: the Flink 2.2.1 jars | 267 MB | no: the base image already has them in `/opt/flink/lib` |
| `pyflink/opt`, `fn_execution`, Python modules | ~70 MB | yes |
| pyarrow, pandas, numpy, apache-beam, grpc, ... | ~420 MB | yes (PyFlink's Python runtime) |
| `__pycache__` / `tests` directories | 87 MB / 60 MB | no |
| pip, setuptools, `python3-pip` / `python3-venv` packages | ~40 MB | no: only to install |

```text
# before: one layer with apt pip + venv, pip into the system Python, every jar twice
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip python3-venv \
    && rm -rf /var/lib/apt/lists/* && ln -sf /usr/bin/python3 /usr/bin/python \
    && pip3 install --no-cache-dir --break-system-packages apache-flink==2.2.1
```

Now the build stage installs PyFlink into a venv, links `pyflink/lib` to `/opt/flink/lib`, and deletes caches, tests
and pip. The final stage copies the venv as a 434 MB layer
([`infra/flink/Dockerfile` L4-L20](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/flink/Dockerfile#L4-L20)):

```dockerfile
FROM flink:2.2.1-scala_2.12-java17 AS build
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3-venv
RUN python3 -m venv /opt/venv && /opt/venv/bin/pip install --no-cache-dir apache-flink==2.2.1
# pyflink/lib is a copy of the Flink 2.2.1 jars already in /opt/flink/lib (267 MB): link instead of copy.
# Bytecode caches and test suites are not needed at run time.
RUN cd /opt/venv/lib/python3.12/site-packages \
    && rm -rf pyflink/lib && ln -s /opt/flink/lib pyflink/lib \
    && find /opt/venv -depth \( -name __pycache__ -o -name tests \) -type d -exec rm -rf {} + \
    && /opt/venv/bin/pip uninstall -y -q pip

FROM flink:2.2.1-scala_2.12-java17
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
COPY --from=build --chown=flink:flink /opt/venv /opt/venv
# `python` (the default python.executable of the Python workers) resolves to the venv
ENV PATH=/opt/venv/bin:$PATH
```

## Airflow: venvs built in a stage, only what a Spark client needs

Before, `fraud/airflow` added these layers to the 2.14 GB Airflow image:

| Layer | Size | Problem |
|---|---:|---|
| JRE + `/opt/spark` copied from the Spark image | 282 + 518 MB | a client does not need Spark's `examples/`, `R/`, `data/`, `tests/` |
| `apache-airflow-providers-apache-spark` | 367 MB | it pulls `pyspark` (342 MB), but `SparkSubmitOperator` only calls the `spark-submit` binary |
| DataHub CLI venv | 1.71 GB | the unused `delta-lake` extra pulled `deltalake` (135 MB) and a second `pyspark` (343 MB) |
| GE venv | 622 MB | includes pip, caches and test suites |
| DataHub plugin | 57 MB | a separate `pip install` layer |

Now [`infra/airflow/Dockerfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile)
builds the venvs in a `venvs` stage and copies only what a Spark client needs:

| Layer | Before | After | How |
|---|---:|---:|---|
| JRE + Spark | 282 + 518 MB | 282 + 484 MB | copy only `bin/`, `jars/` and `python/lib` |
| Spark provider | 367 MB | (in a 34 MB layer) | `--no-deps`, in one pip layer with the DataHub listener and `delta-spark` |
| DataHub CLI venv | 1.71 GB | (in the 1.29 GB below) | no `delta-lake` extra |
| GE + dbt + DataHub venvs | 2.46 GB together | 1.29 GB | built in the `venvs` stage, copied without `__pycache__`, `tests` and pip |

The final stage ([`infra/airflow/Dockerfile` L37-L51](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile#L37-L51)):

```dockerfile
FROM apache/airflow:2.10.5-python3.10
USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
# A Spark client needs bin/, jars/ and the Python libs; examples, R, data, tests and sbin stay in the Spark image.
COPY --from=spark /opt/spark/bin /opt/spark/bin
COPY --from=spark /opt/spark/jars /opt/spark/jars
COPY --from=spark /opt/spark/python/lib /opt/spark/python/lib
COPY --from=spark /opt/spark/RELEASE /opt/spark/RELEASE
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/java/openjdk/bin:$PATH
# dbt-artifacts is a named volume: created here so it is owned by group 0 and writable by uid 185 (spark)
RUN mkdir -p /opt/spark/conf /opt/airflow/dbt-artifacts && chown airflow:0 /opt/airflow/dbt-artifacts \
    && chmod g+rwx /opt/airflow/dbt-artifacts
COPY --from=venvs --chown=airflow:0 /opt/venvs /opt/venvs
```

## Spark: jars baked into a new image

Before, each `spark-submit` downloaded Delta, hadoop-aws (with the 600 MB AWS SDK bundle), the Postgres driver and
OpenLineage through Ivy, Spark's jar downloader. The worker copied them into every application's work directory, and
after a day of Airflow runs these copies filled the disk with 94 GB ([airflow.md](../data-platform/airflow.md#gotchas)).

Now a build stage of [`infra/spark/Dockerfile` L6-L21](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/spark/Dockerfile#L6-L21)
resolves the packages once and copies only the 13 jars Spark does not ship. Copying the whole Ivy directory would add
an older jackson that breaks Spark. The image grows by 0.71 GB once, instead of 600 MB per application. Nothing
downloads at run time, the Thrift Server drops its 13-jar `extraClassPath` workaround, and the worker cleans up
finished applications (`SPARK_WORKER_OPTS`,
[`infra/docker-compose.yaml` L252-L255](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/docker-compose.yaml#L252-L255)).

## Checks after the rebuild

Both slim images pass a functional run. Import checks alone had missed a broken dbt ([Gotchas](#gotchas)). A
PyFlink user-defined function returned `[2, 4, 6]` through the venv, and `spark-submit --version` in Airflow reports
4.1.3.

| Check | Image | Result |
|---|---|---|
| `pipelines/flink/check_windows.py --replay-from "2026-06-01 00:00" --limit 20000` | `fraud/flink:2.2.1` | Exact card windows as before the change: baseline 96.08%, lateness 98.47%, dedup 100.00% ([flink_jobs.md](../data-platform/flink_jobs.md)) |
| `dp2_bronze_to_gold` and `dp3_gold_to_features` for 2026-10-15, including the dbt build with its 22 tests | `fraud/airflow:2.10.5` | both runs `success` |

## Layer order and cache

Each Dockerfile puts what changes least first: base image and system packages, then large dependency installs, then
small files. A new plugin version or Spark image therefore rebuilds only the last layers.

## glibc vs musl

All images stay on glibc bases (Debian or Ubuntu), so the JRE and Spark copied from the Spark image run unchanged in
Airflow. Alpine (musl) would need a musl JRE and would break the manylinux wheels of pyarrow, numpy and grpc.

## Run it

Build the images, then list their sizes:

```bash
docker compose -f infra/docker-compose.yaml --profile batch build                   # fraud/spark, fraud/hive-metastore (fraud/airflow builds FROM fraud/spark)
docker compose -f infra/docker-compose.yaml --profile stream --profile orch build   # fraud/flink, fraud/airflow
docker images --format "table {{.Repository}}:{{.Tag}}\t{{.Size}}\t{{.CreatedSince}}" | grep -E "REPOSITORY|fraud/(spark|flink|airflow|hive)"
docker history fraud/flink:2.2.1 --format "table {{.Size}}\t{{.CreatedBy}}" | cut -c1-140 | head -16
```

## Gotchas

- After the first slim rebuild, all 22 dbt tests failed to compile with `'get_where_subquery' is undefined`. The
  `find ... -name tests` cleanup had deleted dbt's `test` materialization macros, and numpy 2 also imports a `tests`
  module at run time. The cleanup now skips the `dbt` and `numpy` packages
  ([`infra/airflow/Dockerfile` L28-L35](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/airflow/Dockerfile#L28-L35)).

## Limits

- The Layer 2 and Layer 3 images are not part of this comparison: `infra/ml`, `infra/mlflow`, `ml/Dockerfile`,
  `services/*/Dockerfile`, `agents/eval`, `infra/jenkins`, `infra/ansible` and `infra/benchmark`.
