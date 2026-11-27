"""Layer 2: offline -> online store. Scheduled on the Airflow dataset `lakehouse://features`: it runs when DP3 has
published the checked feature rows, for the business day carried by that event (common.DAY).

| Task | What it does |
|---|---|
| `materialize_incremental` | `feast materialize-incremental <day + 1>`: loads into Redis only the rows newer than the last materialization (Feast keeps that watermark in the registry), latest value per card |
| `check_online` | reads a sample of the cards active on the business day back from Redis through the feature service; fails if their stats are missing or older than the offline rows |

Streaming features do not go through here: the push job `push-online` writes them to Redis as they arrive.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

from common import CODE, DAY, DAY_EXPR, DEFAULT_ARGS, FEAST, FEAST_ENV, FEATURES, RELEASE_TAG

with DAG("feast_materialize", schedule=[FEATURES], start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1,
         default_args={**DEFAULT_ARGS, "owner": "ml-platform"}, doc_md=__doc__, tags=["layer2", "feast", RELEASE_TAG]) as dag:
    materialize = BashOperator(
        task_id="materialize_incremental", pool="spark", append_env=True, env=FEAST_ENV,
        bash_command=f"cd {{{{ var.value.feast_repo }}}} && {FEAST}/feast materialize-incremental "
                     f"{{{{ macros.ds_add({DAY_EXPR}, 1) }}}}T00:00:00")   # DP3 rows of day D are stamped D + 1 00:00

    check = BashOperator(
        task_id="check_online", append_env=True, env=FEAST_ENV,
        bash_command=f"{FEAST}/python {CODE}/ml/tools/check_online.py --repo {{{{ var.value.feast_repo }}}} --ds {DAY}")

    materialize >> check
