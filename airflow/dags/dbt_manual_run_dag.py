"""
One-off Manual DBT Run DAG: Silver and Gold layers.

dbt_silver_gold_run (the @daily DAG) gates its dbt run behind an
ExternalTaskSensor per upstream ingestion DAG, matched by exact
logical_date. That works for normal scheduled runs (every DAG shares the
same daily schedule, so logical dates line up), but it does NOT work for an
ad-hoc "I just added/changed a dbt model and want to materialize it now"
run -- a manual trigger's logical_date is the trigger timestamp, which will
not match any upstream DAG's already-successful run, so the sensors just
sit there until they time out.

This DAG is a deliberate escape hatch for that case: schedule=None (never
runs on its own, manual trigger only), no sensors, just "dbt run" against
whatever is already in raw/Silver/Gold right now. Mirrors the same
Cosmos/ProfileConfig/ProjectConfig setup as dbt_silver_gold_run so behavior
is otherwise identical -- this is purely about removing the wait, not about
changing what gets built.

Added 2026-07-20 to materialize ferrovia_matriz_od (railway grain
Origin-Destination matrix) and stg_antt_transp_soja_milho_portos without
waiting on all 11 upstream ingestion DAGs to share a logical_date.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping

DBT_PROJECT_PATH = Path("/opt/airflow/dags/dbt/core")

default_args = {
    "owner": "LAMFO UNB",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

profile_config = ProfileConfig(
    profile_name="core",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_default",
        profile_args={
            "schema": "public",
            "dbname": os.getenv("POSTGRES_DB", "postgres"),
        },
    ),
)

project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
)

render_config = RenderConfig(
    env_vars={"DBT_ALLOW_EXPERIMENTAL_ADAPTERS": "true"},
)

execution_config = ExecutionConfig(
    dbt_executable_path="dbt",
)


@dag(
    "dbt_manual_run",
    default_args=default_args,
    description="ONE-OFF: runs all DBT models (Silver + Gold) immediately, no upstream sensors. Manual trigger only.",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["dbt", "silver", "gold", "transform", "one-off"],
)
def dbt_manual_run() -> None:
    DbtTaskGroup(
        group_id="dbt_models",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args={
            "install_deps": True,
            "env": {"DBT_ALLOW_EXPERIMENTAL_ADAPTERS": "true"},
        },
    )


dbt_manual_run_dag = dbt_manual_run()
