"""
Daily Sync DAG: ONTL ANTT Railway Max Speed.
Synchronizes authorized maximum train speed per railway line segment,
combining the two ONTL endpoints for loaded and empty trains
(antt_velocidademaximatremcarregado / antt_velocidademaximatremvazio) into a
single table tagged by "tipo_trem".

History of the upsert key (kept for context, since this took two wrong
turns before landing here): the two source endpoints each have their own
internal ID column (int_idavelocidademaximatremcarregado /
int_idavelocidademediatremvazio), which don't share a namespace.
  1. A first attempt used a "natural" composite key (ferrovia + linha + km
     inicial/final + tipo_trem). Live data proved that combination is NOT
     unique -- Postgres rejected the batch with a CardinalityViolation.
  2. A second attempt dropped the upsert key entirely (delete current/
     previous year, then plain INSERT). That avoided the crash, but with no
     constraint at all, two manual trigger runs that overlapped in time both
     inserted their own fetch, silently doubling every row in the table.
  3. This version fixes it properly: ClientONTL.get_railway_max_speed() now
     tags every record with a synthesized "id_velocidade_registro" field
     (the loaded endpoint's own ID for tipo_trem="carregado" rows, the empty
     endpoint's own ID for tipo_trem="vazio" rows) -- a single, always-
     populated, genuinely unique value per row. That plus max_active_runs=1
     (so this DAG can never race against itself) closes the loop.
"""

import logging
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.models import Variable

from postgres_helpers import get_postgres_conn
from cliente_postgres import ClientPostgresDB
from client_ontl import ClientONTL

TABLE_NAME = "antt_velocidademaximatrem"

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
    "antt_railway_max_speed_daily_sync",
    default_args=default_args,
    description="Daily incremental synchronization of ANTT authorized max train speed per line segment (loaded + empty) from ONTL API",
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    tags=["antt", "ontl", "ferrovia", "infraestrutura", "daily"],
)
def antt_railway_max_speed_daily_sync() -> None:

    @task
    def sync_railway_max_speed() -> str:
        """
        Fetches authorized max train speed data (loaded + empty trains,
        tagged via tipo_trem and a unified id_velocidade_registro) for the
        current and previous year, upserting into
        raw.antt_velocidademaximatrem.
        """
        ontl_client = ClientONTL()
        conn_str = get_postgres_conn()
        db_client = ClientPostgresDB(conn_str)

        current_year = datetime.now().year
        previous_year = current_year - 1
        target_schema = Variable.get("db_schema_raw", default_var="raw")

        # Best-effort cleanup: two earlier, abandoned attempts at an upsert
        # key each left behind a unique index. Discover and drop every uq_*
        # index left on this table so the create_table/ensure_unique_constraint
        # calls below start from a clean slate. Ignored if none exist.
        try:
            stale_indexes = db_client.execute_query(
                f"SELECT indexname FROM pg_indexes "
                f"WHERE schemaname = '{target_schema}' AND tablename = '{TABLE_NAME}' "
                f"AND indexname LIKE 'uq_%';"
            )
            for (index_name,) in stale_indexes:
                db_client.execute_non_query(f"DROP INDEX IF EXISTS {target_schema}.{index_name};")
                logging.info(f"Dropped stale unique index {index_name}")
        except Exception as e:
            logging.info(f"Skipping stale index cleanup: {e}")

        all_records = []

        logging.info(f"Fetching railway max speed data for current year: {current_year}")
        current_data = ontl_client.get_railway_max_speed(ano=current_year)
        if current_data:
            all_records.extend(current_data)
            logging.info(f"Retrieved {len(current_data)} records for {current_year}")

        logging.info(f"Fetching railway max speed data for previous year: {previous_year}")
        previous_data = ontl_client.get_railway_max_speed(ano=previous_year)
        if previous_data:
            all_records.extend(previous_data)
            logging.info(f"Retrieved {len(previous_data)} records for {previous_year}")

        if not all_records:
            logging.warning("No records fetched from ONTL API.")
            return "No records ingested."

        db_client.insert_data(
            data=all_records,
            table_name=TABLE_NAME,
            schema=target_schema,
            conflict_fields=["id_velocidade_registro", "tipo_trem"],
        )

        logging.info(f"Successfully processed and upserted {len(all_records)} railway max speed records.")
        return f"Ingested {len(all_records)} records for years {previous_year} and {current_year}."

    sync_railway_max_speed()

antt_railway_max_speed_daily_sync_dag = antt_railway_max_speed_daily_sync()
