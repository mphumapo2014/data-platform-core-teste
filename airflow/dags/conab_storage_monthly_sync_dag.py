"""
Monthly Sync DAG: ONTL Warehouse Capacities (Dataset-898).
Synchronizes quantity and static capacity of warehouses per municipality monthly,
ensuring current and previous year updates are captured and preserved.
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
    "conab_storage_monthly_sync",
    default_args=default_args,
    description="Monthly incremental synchronization of CONAB storage capacities from ONTL API",
    schedule="@monthly",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["conab", "ontl", "armazens", "monthly"],
)
def conab_storage_monthly_sync() -> None:

    @task
    def sync_storage_capacities() -> str:
        """
        Fetches storage capacity data for the current and previous year,
        merging and upserting into conab_qtdcapacidarmazenmunicipio.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1

        all_records = []

        # Fetch current year data
        logging.info(f"Fetching warehouse capacity data for current year: {current_year}")
        current_data = ontl_client.get_warehouse_capacities(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        # Fetch previous year data to catch late updates and revisions
        logging.info(f"Fetching warehouse capacity data for previous year: {previous_year}")
        previous_data = ontl_client.get_warehouse_capacities(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        # Get target schema from Airflow Variable to allow easy override in Staging or Production
        target_schema = Variable.get("db_schema_raw", default_var="raw")

        # Insert/Upsert into the database.
        # Since int_idaqtdcapacidarmazenmunicipio is the PRIMARY KEY,
        # conflicts on this ID will result in updating the row with the latest API values,
        # preserving all historical records from other years/IDs intact.
        db_client.insert_data(
            data=all_records,
            table_name="conab_qtdcapacidarmazenmunicipio",
            schema=target_schema,
            conflict_fields=["int_idaqtdcapacidarmazenmunicipio"]
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    # Execution flow
    sync_storage_capacities()

conab_storage_monthly_sync_dag = conab_storage_monthly_sync()
