"""
Daily Sync DAG: ONTL ANTT Railway Terminals.
Synchronizes railway terminals per station, with static wagon/TU capacity
and average load/unload times.
Source: antt_terminalferroviario (ONTL).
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

@dag(
    "antt_railway_terminals_daily_sync",
    default_args=default_args,
    description="Daily incremental synchronization of ANTT railway terminals (capacity, load/unload times) from ONTL API",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["antt", "ontl", "ferrovia", "terminais", "infraestrutura", "daily"],
)
def antt_railway_terminals_daily_sync() -> None:

    @task
    def sync_railway_terminals() -> str:
        """
        Fetches railway terminal data for the current and previous year,
        merging and upserting into raw.antt_terminalferroviario.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1

        all_records = []

        logging.info(f"Fetching railway terminal data for current year: {current_year}")
        current_data = ontl_client.get_railway_terminals(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        logging.info(f"Fetching railway terminal data for previous year: {previous_year}")
        previous_data = ontl_client.get_railway_terminals(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        target_schema = Variable.get("db_schema_raw", default_var="raw")

        db_client.insert_data(
            data=all_records,
            table_name="antt_terminalferroviario",
            schema=target_schema,
            conflict_fields=["int_idaterminalferroviario"]
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} railway terminal records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    sync_railway_terminals()

antt_railway_terminals_daily_sync_dag = antt_railway_terminals_daily_sync()
