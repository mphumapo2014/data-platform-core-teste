"""
Daily Sync DAG: ONTL ANTT Railway Grain-to-Port Destination (Anuário).
Synchronizes the annual soybean+corn tonnage reaching port facilities
nationally, split by modal (railway/inland waterway/highway).

SCHEMA VALIDATED 2026-07-20 against a live sample: the row granularity is
one row per year (int_ano, vhr_ferroviario, flt_navinterior,
flt_rodoviario) -- no per-railway or per-port breakdown despite the dataset
name. It is NOT a source for the railway Origin-Destination matrix (see
antt_movimentacaocarga / stg_antt_movimentacaocarga for that instead). The
Silver model stg_antt_transp_soja_milho_portos consumes this table.

This task still does NOT upsert on int_ano as a conflict key, because the
live API itself returns 2-7 duplicate identical rows per year (confirmed,
not an artifact of our ingestion) -- an upsert key would just silently keep
one arbitrary duplicate instead of surfacing the issue. Instead it deletes
the current/previous year's rows and re-inserts them fresh on every run
(deduplication happens downstream in the Silver model via SELECT DISTINCT),
avoiding both silent data loss and unbounded duplication across runs.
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

TABLE_NAME = "vw_anuario_transpsojamilhoinstportuarias"

@dag(
    "antt_railway_grain_port_destination_daily_sync",
    default_args=default_args,
    description="Daily sync of ANTT soja/milho tonnage reaching port facilities by modal from ONTL API (schema validated 2026-07-20)",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,  # delete-then-insert has no upsert key; overlapping runs would double-insert
    tags=["antt", "ontl", "ferrovia", "porto", "soja", "milho", "anuario", "daily"],
)
def antt_railway_grain_port_destination_daily_sync() -> None:

    @task
    def sync_railway_grain_port_destination() -> str:
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1
        target_schema = Variable.get("db_schema_raw", default_var="raw")

        # Best-effort cleanup of the years we're about to reload. Ignored if
        # the table doesn't exist yet (first run).
        try:
            db_client.execute_non_query(
                f"DELETE FROM {target_schema}.{TABLE_NAME} "
                f"WHERE int_ano IN ({previous_year}, {current_year});"
            )
        except Exception as e:
            logging.info(f"Skipping pre-delete (table likely doesn't exist yet): {e}")

        all_records = []

        logging.info(f"Fetching railway grain-port-destination data for current year: {current_year}")
        current_data = ontl_client.get_railway_grain_port_destination(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        logging.info(f"Fetching railway grain-port-destination data for previous year: {previous_year}")
        previous_data = ontl_client.get_railway_grain_port_destination(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        # No conflict_fields: the live API itself returns duplicate rows per
        # year (confirmed), so we rely on the delete-then-insert above
        # instead of an upsert key. Deduplication happens downstream in
        # stg_antt_transp_soja_milho_portos.
        db_client.insert_data(
            data=all_records,
            table_name=TABLE_NAME,
            schema=target_schema,
        )

        logging.info(f"Successfully inserted {len(all_records)} railway grain-port-destination records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    sync_railway_grain_port_destination()

antt_railway_grain_port_destination_daily_sync_dag = antt_railway_grain_port_destination_daily_sync()
