import logging
from airflow.providers.postgres.hooks.postgres import PostgresHook

def get_postgres_conn(conn_id: str = "postgres_default") -> str:
    """Obtains the connection string from an Airflow Postgres Connection Hook."""
    try:
        hook = PostgresHook(postgres_conn_id=conn_id)
        conn = hook.get_conn()
        try:
            schema = conn.info.dbname
            logging.info(
                f"[postgres_helpers] Obtained PostgreSQL connection: "
                f"dbname={schema}, user={conn.info.user}, "
                f"host={conn.info.host}, port={conn.info.port}"
            )
            return (
                f"dbname={schema} user={conn.info.user} password={conn.info.password} "
                f"host={conn.info.host} port={conn.info.port}"
            )
        finally:
            conn.close()
    except Exception as e:
        logging.error(f"Failed to obtain PostgreSQL connection for conn_id {conn_id}: {e}")
        raise
