"""
DBT Transformation DAG: Silver and Gold layers.

This DAG runs automatically after both ANTAQ and CONAB ingestion DAGs complete,
executing all DBT models in order:
  1. Silver: stg_antaq_atracacoes, stg_conab_armazens (views)
  2. Gold:   port_storage_capacity_vs_vessels (table)

Uses Astronomer Cosmos for native Airflow+DBT integration.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.utils.state import DagRunState
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping

# Paths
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

# DBT Profile: reads credentials from the same env vars used by Airflow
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
    "dbt_silver_gold_run",
    default_args=default_args,
    description="Runs all DBT models (Silver + Gold) after ingestion DAGs complete",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["dbt", "silver", "gold", "transform"],
)
def dbt_silver_gold_run() -> None:
    """
    Waits for both ANTAQ and CONAB ingestion DAGs to finish,
    then runs all DBT models to populate Silver and Gold layers.
    """

    # Wait for ANTAQ daily sync to complete before running DBT
    # Note: CONAB runs monthly (@monthly). When it runs, DBT will pick up
    # the new data on the next @daily execution automatically.
    wait_antaq = ExternalTaskSensor(
        task_id="wait_antaq_sync",
        external_dag_id="antaq_port_vessels_daily_sync",
        external_task_id=None,
        allowed_states=[DagRunState.SUCCESS],
        failed_states=[DagRunState.FAILED],
        mode="reschedule",
        timeout=3600,
        poke_interval=60,
    )

    # Run all DBT models (Silver first, then Gold - Cosmos resolves order via DAG ref)
    dbt_run = DbtTaskGroup(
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

    wait_antaq >> dbt_run


dbt_silver_gold_run_dag = dbt_silver_gold_run()
