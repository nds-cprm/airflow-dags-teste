import logging


log = logging.getLogger("airflow.task")

# Porta padrão do Postgres, usada quando a Connection não informa a porta
POSTGRES_DEFAULT_PORT = 5432


def get_postgres_table_colums(hook, schema, table):
    get_cols_sql = "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position;"
    survey_column_names = tuple([row[0] for row in tuple(hook.get_records(get_cols_sql, (schema, table)))])
    log.info("Column names for %s.%s: %s", schema, table, ", ".join(survey_column_names))
    return survey_column_names


def postgres_dataset_uri(conn, schema: str, table: str) -> str:
    """URI do Dataset de uma tabela Postgres: postgres://host:porta/banco/schema/tabela (formato AIP-60).

    `conn` é a Connection do Airflow. Sem porta cadastrada, usa 5432: a URI com "None" no lugar da porta não segue o
    AIP-60, e o Airflow avisa a cada evento.
    """
    port = conn.port or POSTGRES_DEFAULT_PORT
    return f"postgres://{conn.host}:{port}/{conn.schema}/{schema}/{table}"
