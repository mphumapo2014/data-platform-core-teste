"""
Daily Sync DAG: ONTL ANTT Train Movements.
Synchronizes the number of cargo trains moved per railway/month.
Source: antt_movimentotrensdecarga (ONTL).

Note on the fallback-year logic below: confirmed live on 2026-07-18 that this
dataset lags ANTT's publication schedule -- int_ano=2025 and int_ano=2026
both returned 0 records, while 2020-2024 each returned 144-156 records. Since
this DAG runs daily with current_year/previous_year, that meant the raw
table would never get created (and the downstream Silver model would stay
broken) until ANTT eventually publishes 2025/2026 data. Rather than wait
indefinitely, if both the current and previous year come back empty we walk
backwards a few more years to seed the table with the latest real data that
does exist. Once ANTT publishes newer data, the normal current/previous-year
fetch above will pick it up automatically and this fallback simply won't
trigger anymore.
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
    "antt_train_movements_daily_sync",
    default_args=default_args,
    description="Daily incremental synchronization of ANTT cargo train movements per railway/month from ONTL API",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["antt", "ontl", "ferrovia", "trens", "daily"],
)
def antt_train_movements_daily_sync() -> None:

    @task
    def sync_train_movements() -> str:
        """
        Fetches cargo train movement data for the current and previous year,
        merging and upserting into raw.antt_movimentotrensdecarga.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1

        all_records = []

        logging.info(f"Fetching train movement data for current year: {current_year}")
        current_data = ontl_client.get_train_movements(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        logging.info(f"Fetching train movement data for previous year: {previous_year}")
        previous_data = ontl_client.get_train_movements(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning(
                f"No records for {previous_year}/{current_year}; "
                f"falling back to the latest earlier year with data."
            )
            for fallback_year in range(previous_year - 1, previous_year - 6, -1):
                fallback_data = ontl_client.get_train_movements(ano=fallback_year)
                if fallback_data:
                    all_records.extend(fallback_data)
                    logging.info(
                        f"Fallback year {fallback_year} returned {len(fallback_data)} records; using it."
                    )
                    break

        if not all_records:
            logging.warning("No records fetched from ONTL API (including fallback years).")
            return "No records ingested."

        target_schema = Variable.get("db_schema_raw", default_var="raw")

        db_client.insert_data(
            data=all_records,
            table_name="antt_movimentotrensdecarga",
            schema=target_schema,
            conflict_fields=["int_idamovimentotrensdecarga"]
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} train movement records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    sync_train_movements()

antt_train_movements_daily_sync_dag = antt_train_movements_daily_sync()
