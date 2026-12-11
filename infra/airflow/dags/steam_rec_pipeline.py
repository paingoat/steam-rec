"""steam_rec_pipeline: (fixture ->) ingest -> silver -> gold -> train -> evaluate -> recommend on the Spark cluster.

Each task is one Spark application in client mode: the driver runs in the airflow container, executors on
spark-worker-1/2, lake on SILO (s3a://steam-rec-cluster). Stages are idempotent per run_id (stage markers in the lake), so a
retry or a re-trigger with the same run_id skips finished stages. Trigger it manually from the UI (127.0.0.1:8088).
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import DAG, Param
except ImportError:  # Airflow 2 (only for import checks)
    from airflow import DAG
    from airflow.models.param import Param
    from airflow.operators.bash import BashOperator

STAGES = ["silver", "gold", "train", "evaluate", "recommend"]
RUN_ID = ("{{ params.run_id if params.run_id else 'af-' ~ dag_run.start_date.strftime('%Y%m%dT%H%M%S') "
          "~ '-' ~ params.scale }}")
CLI = "steam-rec --log-level INFO"

with DAG(
    dag_id="steam_rec_pipeline",
    description="Spark batch pipeline on the standalone cluster (env cluster)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,   # one driver at a time: the laptop budget has room for one Spark app
    max_active_tasks=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    params={
        "scale": Param("fixture", enum=["fixture", "smoke", "dev", "full"],
                       description="dev/full need STEAM_REC_ALLOW_CLUSTER_HEAVY=1 (VPS, infra/.env.vps)"),
        "run_id": Param("", type="string", description="empty = af-<start>-<scale>; reuse one to resume"),
        "ingest_fixture": Param(True, type="boolean",
                                description="generate the synthetic dataset and ingest it as a new Bronze snapshot"),
    },
    tags=["steam-rec", "spark"],
) as dag:
    ingest = BashOperator(
        task_id="ingest",
        bash_command=(
            "{% if params.ingest_fixture %}"
            f"{CLI} fixture --out /tmp/fixture-raw && {CLI} ingest --env cluster --raw-dir /tmp/fixture-raw"
            "{% else %}echo 'ingest skipped: using the latest Bronze snapshot'{% endif %}"
        ),
    )
    prev = ingest
    for stage in STAGES:
        t = BashOperator(
            task_id=stage,
            bash_command=f"{CLI} run {stage} --env cluster --scale {{{{ params.scale }}}} --run-id {RUN_ID}",
        )
        prev >> t
        prev = t
