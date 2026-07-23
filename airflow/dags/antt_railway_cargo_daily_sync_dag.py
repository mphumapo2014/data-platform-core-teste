"""
Daily Sync DAG: ONTL ANTT Railway Cargo Movement (Dataset-870).
Synchronizes station-to-station railway cargo movement (TU/TKU by merchandise),
ensuring current and previous year updates are captured and preserved.
This is the core dataset for the grain flow (soja/milho) rail corridor analysis.
"""

import logging
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.models import Variable

# Importing from the shared pipeline reference components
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

@dag(
    "antt_railway_cargo_daily_sync",
    default_args=default_args,
    description="Daily incremental synchronization of ANTT railway cargo movement (TU/TKU) from ONTL API",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["antt", "ontl", "ferrovia", "daily"],
)
def antt_railway_cargo_daily_sync() -> None:

    @task
    def sync_railway_cargo() -> str:
        """
        Fetches railway cargo movement data for the current and previous year,
        merging and upserting into raw.antt_movimentacaocarga.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1

        all_records = []

        # Fetch current year data
        logging.info(f"Fetching railway cargo movement data for current year: {current_year}")
        current_data = ontl_client.get_railway_cargo_movement(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        # Fetch previous year data to catch late updates and revisions
        logging.info(f"Fetching railway cargo movement data for previous year: {previous_year}")
        previous_data = ontl_client.get_railway_cargo_movement(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        # Get target schema from Airflow Variable to allow easy override in Staging or Production
        target_schema = Variable.get("db_schema_raw", default_var="raw")

        # Insert/Upsert into the database.
        # int_idamovimentacaocarga is NOT globally unique across years -- it
        # resets per year at the source (confirmed 2026-07-19 via the
        # historical backfill: fetching 2007-2026 caused each later year to
        # silently overwrite the previous one through ON CONFLICT DO UPDATE,
        # since two different years can share the same int_idamovimentacaocarga
        # value). int_ano is included in the conflict key so cross-year
        # collisions insert as new rows instead of overwriting.
        db_client.insert_data(
            data=all_records,
            table_name="antt_movimentacaocarga",
            schema=target_schema,
            conflict_fields=["int_ano", "int_idamovimentacaocarga"]
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} railway cargo records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    # Execution flow
    sync_railway_cargo()

antt_railway_cargo_daily_sync_dag = antt_railway_cargo_daily_sync()
