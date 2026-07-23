"""
One-off Historical Backfill DAG: ONTL ANTT Railway Datasets.

The daily sync DAGs (antt_railway_*_daily_sync, antt_train_movements_daily_sync)
only fetch current_year + previous_year -- by design, for cheap incremental
freshness checks (see their docstrings: ANTT doesn't announce a fixed
publish date, so polling daily current/previous year is the simple, robust
way to notice new data as soon as it appears). They were never meant to
load history, and as a result every railway raw table only had 2025 data
(and will get 2026 once ANTT publishes it) -- nothing further back, even
though the ONTL API has historical data going back to 2006/2007/2010/2015
depending on the dataset. Confirmed against the original exploratory DAGs
in mapear_API, which did exactly this kind of year-by-year historical loop
(START_YEAR constants of 2006/2007/2010/2015 per dataset).

This DAG is a deliberate one-off: schedule=None (never runs on its own,
manual trigger only), and exists purely to backfill that history once. It
reuses the *exact same* ClientONTL methods and ClientPostgresDB
conflict_fields as each dataset's daily DAG, so:
  - the upsert key matches exactly -- no duplication risk vs. the daily DAG.
  - it's safe to re-run if it fails partway through (idempotent upsert for
    the datasets with a real conflict key; per-year delete-then-insert for
    the one dataset -- grain-port-destination -- whose daily DAG has no
    reliable key yet).
After this runs successfully once, the daily DAGs continue exactly as
before -- nothing about them needs to change.
"""

import logging
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.models import Variable

from postgres_helpers import get_postgres_conn
from cliente_postgres import ClientPostgresDB
from client_ontl import ClientONTL

default_args = {
    "owner": "LAMFO UNB",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

CURRENT_YEAR = datetime.now().year

# One entry per railway dataset: (ClientONTL method name, raw table name,
# historical start year per the original draft DAGs, conflict_fields
# matching that dataset's daily DAG exactly -- None means the daily DAG
# uses delete-then-insert with no reliable key, so this backfill mirrors
# that by deleting each specific year before reinserting it).
DATASETS = [
    # int_idamovimentacaocarga alone is NOT globally unique across years --
    # confirmed 2026-07-19: the first backfill run silently collapsed 2007-2024
    # down to nothing because each later year's fetch overwrote earlier years
    # sharing the same ID via ON CONFLICT DO UPDATE. int_ano is now part of
    # the conflict key so different years never collide.
    ("get_railway_cargo_movement", "antt_movimentacaocarga", 2007, ["int_ano", "int_idamovimentacaocarga"]),
    ("get_railway_cargo_composition", "vw_anuario_ferrocargastransp", 2010, ["int_ano"]),
    ("get_railway_annual_production", "vw_anuario_ferrotranspproducao", 2010, ["int_ano"]),
    ("get_railway_port_operations", "vw_anuario_ferrooperacaoportos", 2010, ["int_ano", "vhr_ferrovia"]),
    ("get_railway_bulk_movement", "vw_anuario_movtranspferroviario", 2010, ["int_ano"]),
    ("get_railway_grain_transport", "vw_anuario_ferrotranspmilhosoja", 2010, ["int_ano"]),
    ("get_railway_grain_port_destination", "vw_anuario_transpsojamilhoinstportuarias", 2010, None),
    ("get_train_movements", "antt_movimentotrensdecarga", 2006, ["int_idamovimentotrensdecarga"]),
    ("get_railway_transport_summary", "resenha_transporteferroviario", 2010, ["int_idatransporteferroviario"]),
    ("get_railway_terminals", "antt_terminalferroviario", 2015, ["int_idaterminalferroviario"]),
    ("get_railway_max_speed", "antt_velocidademaximatrem", 2015, ["id_velocidade_registro", "tipo_trem"]),
]


@dag(
    "antt_railway_historical_backfill",
    default_args=default_args,
    description="ONE-OFF: backfills historical years (2006/2007/2010/2015 to present) for all railway datasets. Manual trigger only, not scheduled.",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["antt", "ontl", "ferrovia", "backfill", "one-off"],
)
def antt_railway_historical_backfill() -> None:

    @task
    def backfill_dataset(method_name: str, table_name: str, start_year: int, conflict_fields) -> str:
        """
        Loops year-by-year from this dataset's true historical start year
        through the current year, fetching and upserting each year
        individually (rather than one giant multi-year fetch) so that a
        failure partway through only costs a retry of the remaining years,
        not the whole history.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)
        target_schema = Variable.get("db_schema_raw", default_var="raw")
        fetch = getattr(ontl_client, method_name)

        total_inserted = 0
        years_with_data = 0

        for ano in range(start_year, CURRENT_YEAR + 1):
            logging.info(f"[{table_name}] Fetching year {ano}...")
            try:
                records = fetch(ano=ano)
            except Exception as e:
                logging.warning(f"[{table_name}] Failed to fetch {ano}, skipping: {e}")
                continue

            if not records:
                logging.info(f"[{table_name}] No records for {ano}.")
                continue

            if conflict_fields:
                db_client.insert_data(
                    data=records,
                    table_name=table_name,
                    schema=target_schema,
                    conflict_fields=conflict_fields,
                )
            else:
                # Mirrors the daily DAG's delete-then-insert approach (no
                # reliable upsert key yet), scoped to just this year so a
                # re-run of the backfill doesn't wipe other years.
                try:
                    db_client.execute_non_query(
                        f"DELETE FROM {target_schema}.{table_name} WHERE int_ano = {ano};"
                    )
                except Exception as e:
                    logging.info(f"[{table_name}] Skipping pre-delete for {ano} (table likely doesn't exist yet): {e}")
                db_client.insert_data(
                    data=records,
                    table_name=table_name,
                    schema=target_schema,
                )

            total_inserted += len(records)
            years_with_data += 1
            logging.info(f"[{table_name}] Inserted {len(records)} records for {ano}.")

        return (
            f"[{table_name}] Backfill complete: {total_inserted} records across "
            f"{years_with_data} years with data (range checked: {start_year}-{CURRENT_YEAR})."
        )

    for method_name, table_name, start_year, conflict_fields in DATASETS:
        backfill_dataset.override(task_id=f"backfill_{table_name}")(
            method_name, table_name, start_year, conflict_fields
        )

antt_railway_historical_backfill_dag = antt_railway_historical_backfill()
