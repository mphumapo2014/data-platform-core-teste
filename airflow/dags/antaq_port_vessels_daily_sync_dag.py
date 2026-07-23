"""
Daily Sync DAG: ONTL ANTAQ Vessel Dockings (Dataset-896).
Synchronizes port vessel arrivals and operations daily,
ensuring real-time logs for the current and previous year are updated and preserved.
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
    "antaq_port_vessels_daily_sync",
    default_args=default_args,
    description="Daily incremental synchronization of ANTAQ vessel dockings from ONTL API",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["antaq", "ontl", "portos", "daily"],
)
def antaq_port_vessels_daily_sync() -> None:

    @task
    def sync_port_vessels() -> str:
        """
        Fetches vessel docking data for the current and previous year,
        merging and upserting into raw.antaq_atracacaoembarcacao.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1

        all_records = []

        # Fetch current year data
        logging.info(f"Fetching vessel docking data for current year: {current_year}")
        current_data = ontl_client.get_port_vessels(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        # Fetch previous year data to catch late updates and revisions
        logging.info(f"Fetching vessel docking data for previous year: {previous_year}")
        previous_data = ontl_client.get_port_vessels(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        # Get target schema from Airflow Variable to allow easy override in Staging or Production
        target_schema = Variable.get("db_schema_raw", default_var="raw")

        # Insert/Upsert into the database.
        # int_idaatracacaoembarcacao is NOT globally unique across years -- confirmed
        # 2026-07-20 via a real failure: the 2026-07-15 run failed with "ON CONFLICT
        # DO UPDATE command cannot affect row a second time" because this task merges
        # current_year + previous_year into a single batch, and two dockings (one from
        # each year) shared the same int_idaatracacaoembarcacao value. This is the same
        # class of bug found and fixed the same day in antt_movimentacaocarga (see
        # antt_railway_cargo_daily_sync_dag.py): the ID resets per year at the source.
        # int_ano is included in the conflict key so cross-year collisions insert as
        # new rows instead of colliding within the same upsert command.
        db_client.insert_data(
            data=all_records,
            table_name="antaq_atracacaoembarcacao",
            schema=target_schema,
            conflict_fields=["int_ano", "int_idaatracacaoembarcacao"]
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} vessel docking records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    # Execution flow
    sync_port_vessels()

antaq_port_vessels_daily_sync_dag = antaq_port_vessels_daily_sync()
