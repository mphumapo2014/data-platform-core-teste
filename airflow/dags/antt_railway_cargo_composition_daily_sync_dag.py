"""
Daily Sync DAG: ONTL ANTT Railway Cargo Composition (Anuário).
Synchronizes the annual share (%) of main cargo groups transported by
railway (agricultural bulk vs. iron ore vs. others), one row per year.
Source: vw_anuario_ferrocargastransp (ONTL).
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
    "antt_railway_cargo_composition_daily_sync",
    default_args=default_args,
    description="Daily incremental synchronization of ANTT railway cargo composition (% by group) from ONTL API",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["antt", "ontl", "ferrovia", "anuario", "daily"],
)
def antt_railway_cargo_composition_daily_sync() -> None:

    @task
    def sync_railway_cargo_composition() -> str:
        """
        Fetches railway cargo composition data (annual, one row per year)
        for the current and previous year, upserting into
        raw.vw_anuario_ferrocargastransp.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1

        all_records = []

        logging.info(f"Fetching railway cargo composition data for current year: {current_year}")
        current_data = ontl_client.get_railway_cargo_composition(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        logging.info(f"Fetching railway cargo composition data for previous year: {previous_year}")
        previous_data = ontl_client.get_railway_cargo_composition(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        target_schema = Variable.get("db_schema_raw", default_var="raw")

        db_client.insert_data(
            data=all_records,
            table_name="vw_anuario_ferrocargastransp",
            schema=target_schema,
            conflict_fields=["int_ano"]
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} railway cargo composition records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    sync_railway_cargo_composition()

antt_railway_cargo_composition_daily_sync_dag = antt_railway_cargo_composition_daily_sync()
