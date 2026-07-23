"""
Daily Sync DAG: ONTL ANTT Railway Grain Transport (Anuário).
Synchronizes annual soybean, corn and soybean meal volumes transported by
railway, one row per year. Directly relevant to the grain corridor analysis.
Source: vw_anuario_ferrotranspmilhosoja (ONTL).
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
    "antt_railway_grain_transport_daily_sync",
    default_args=default_args,
    description="Daily incremental synchronization of ANTT soybean/corn/soybean-meal railway transport volumes from ONTL API",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["antt", "ontl", "ferrovia", "soja", "milho", "anuario", "daily"],
)
def antt_railway_grain_transport_daily_sync() -> None:

    @task
    def sync_railway_grain_transport() -> str:
        """
        Fetches soybean/corn/soybean-meal railway transport data (one row
        per year) for the current and previous year, upserting into
        raw.vw_anuario_ferrotranspmilhosoja.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1

        all_records = []

        logging.info(f"Fetching railway grain transport data for current year: {current_year}")
        current_data = ontl_client.get_railway_grain_transport(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        logging.info(f"Fetching railway grain transport data for previous year: {previous_year}")
        previous_data = ontl_client.get_railway_grain_transport(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        target_schema = Variable.get("db_schema_raw", default_var="raw")

        db_client.insert_data(
            data=all_records,
            table_name="vw_anuario_ferrotranspmilhosoja",
            schema=target_schema,
            conflict_fields=["int_ano"]
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} railway grain transport records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    sync_railway_grain_transport()

antt_railway_grain_transport_daily_sync_dag = antt_railway_grain_transport_daily_sync()
