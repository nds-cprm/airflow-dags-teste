from pendulum import duration, today


# Argumentos padrão compartilhados por todas as DAGs do SGB (geoquímica, geobank etc.)
# Sem 'email': as notificações por e-mail estão desligadas. Se forem ativadas, configurar o destinatário
# por Variable/Connection, e não no código.
default_args = {
    'owner': 'digeop',
    'depends_on_past': False,
    # Equivalente ao antigo days_ago(2) (removido no Airflow 3)
    'start_date': today("UTC").add(days=-2),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': duration(minutes=10),
}
