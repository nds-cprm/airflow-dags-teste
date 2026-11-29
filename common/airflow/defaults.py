from pendulum import datetime, duration


# Data fixa de início, com fuso. Uma data dinâmica (ex.: today().add(days=-2)) muda a cada parse e confunde o
# agendador; com catchup=False, uma data no passado não gera execuções atrasadas.
START_DATE = datetime(2026, 1, 1, tz="UTC")


# Argumentos padrão das tasks, compartilhados por todas as DAGs do SGB (geoquímica, Geobank, Siagas).
# Sem 'email': as notificações por e-mail estão desligadas. Se forem ativadas, configurar o destinatário
# por Variable/Connection, e não no código.
default_args = {
    'owner': 'digeop',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': duration(minutes=10),
}


# Argumentos padrão da DAG (não valem em default_args, que é só das tasks). Uso:
#   @dag(..., default_args=default_args, **{**dag_defaults, **etl_conf.dagArgs})
# assim o dagArgs do YAML pode sobrescrever qualquer um deles.
dag_defaults = {
    'start_date': START_DATE,
    # Não recupera execuções atrasadas ao ligar um agendamento (o airflow.cfg vem com catchup_by_default = True)
    'catchup': False,
    # Uma execução por vez: execuções simultâneas da mesma DAG sobrescreveriam os mesmos arquivos silver
    'max_active_runs': 1,
}
