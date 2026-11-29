from airflow import DAG
from airflow.operators.python import PythonOperator

# from sgb.common.opensearch.operators import TemplatedOpenSearchCreateIndexOperator
# from sgb.common.opensearch.functions import (
#     bootstrap_alias_logic, 
#     generate_index_name_logic, 
#     stream_heavy_spatial_load_logic, 
#     atomic_alias_switch_and_cleanup_logic
# )
# from sgb.common.opensearch.templates import INDEX_BODY_TEMPLATE

from sgb.common.airflow.defaults import dag_defaults, default_args
from sgb.common.airflow.models import DestinationConfig, ETLConfig, SourceConfig
from sgb.etl.siagas.functions import extract_data_from_siagas

# ALIAS_NAME = "litoestratigrafia_1m" 
# PARQUET_FILE_PATH = "/home/mota/vscode/airflow/airflow-spatial/data/tmp/litoestratigrafia_1000000/silver/litoestratigrafia_1000000_new.parquet"


# Configuração mínima, no código (sem YAML): só o banco de destino. Os padrões dos params vêm das Variables.
# destination ainda não é usado: o Siagas não grava em banco (termina no GeoParquet bronze). Ao criar a carga,
# complete source/destination (schema, table) aqui ou mova a configuração para um YAML.
etl_conf = ETLConfig(
    name="siagas",
    schedule=None,  # "@daily"
    tags=["siagas", "sqlserver"],
    source=SourceConfig(),
    destination=DestinationConfig(to="dht"),
)
dag_params = etl_conf.build_dag_params()


# Declaração clássica da DAG
with DAG(
    dag_id=etl_conf.name,
    schedule=etl_conf.schedule,
    tags=etl_conf.tags,
    default_args=default_args,
    params=dag_params,
    # start_date fixo, catchup=False e max_active_runs=1 (padrão de todas as DAGs do sgb)
    **dag_defaults,
) as dag:
    task_extract_from_siagas = PythonOperator(
        task_id="extract_from_siagas",
        python_callable=extract_data_from_siagas,
        # O Airflow renderiza os templates de etl_conf (op_kwargs é template field)
        op_kwargs={"etl": etl_conf},
    )