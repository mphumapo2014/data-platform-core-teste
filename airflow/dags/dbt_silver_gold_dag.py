"""
DBT Transformation DAG: Silver and Gold layers.

This DAG runs automatically after the daily ingestion DAGs complete
(ANTAQ ports + the full set of ANTT railway DAGs; CONAB is monthly and is
picked up on whichever daily run follows it), executing all DBT models:
  1. Silver: stg_antaq_atracacoes, stg_conab_armazens, stg_antt_* (views)
  2. Gold:   port_storage_capacity_vs_vessels (table)

Uses Astronomer Cosmos for native Airflow+DBT integration.

Note on the wait sensors: ExternalTaskSensor matches by exact logical_date,
which lines up correctly for normal @daily SCHEDULED runs of this DAG (every
DAG below shares the same daily schedule, so their logical dates coincide).
It does NOT line up for ad-hoc MANUAL triggers of this DAG (a manual run's
logical_date won't match any scheduled run of the upstream DAGs) -- for
one-off manual dbt testing, trigger with a --logical-date matching an
already-successful run of the DAGs below instead of relying on this sensor.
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

# All daily ingestion DAGs whose data feeds a Silver/Gold model. CONAB is
# deliberately excluded here (it's @monthly, so its logical_date never lines
# up with this @daily DAG's own logical_date -- it's picked up naturally on
# whichever daily dbt run follows a monthly CONAB run).
UPSTREAM_DAILY_DAGS = [
    "antaq_port_vessels_daily_sync",
    "antt_railway_cargo_daily_sync",
    "antt_railway_cargo_composition_daily_sync",
    "antt_railway_annual_production_daily_sync",
    "antt_railway_port_operations_daily_sync",
    "antt_railway_bulk_movement_daily_sync",
    "antt_railway_grain_transport_daily_sync",
    "antt_train_movements_daily_sync",
    "antt_railway_transport_summary_daily_sync",
    "antt_railway_terminals_daily_sync",
    "antt_railway_max_speed_daily_sync",
    "antt_railway_grain_port_destination_daily_sync",
]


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
    Waits for the ANTAQ + all ANTT railway ingestion DAGs to finish,
    then runs all DBT models to populate Silver and Gold layers.
    """

    # One reschedule-mode sensor per upstream DAG, all gating dbt_run.
    wait_tasks = [
        ExternalTaskSensor(
            task_id=f"wait_{dag_id}",
            external_dag_id=dag_id,
            external_task_id=None,
            allowed_states=[DagRunState.SUCCESS],
            failed_states=[DagRunState.FAILED],
            mode="reschedule",
            timeout=3600,
            poke_interval=60,
        )
        for dag_id in UPSTREAM_DAILY_DAGS
    ]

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

    wait_tasks >> dbt_run


dbt_silver_gold_run_dag = dbt_silver_gold_run()
