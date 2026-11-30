from airflow.decorators import dag, task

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
    description="Extração dos pontos do Siagas (SQL Server) para GeoParquet na camada bronze",
    tags=["siagas", "sqlserver"],
    source=SourceConfig(),
    destination=DestinationConfig(to="dht"),
)
dag_params = etl_conf.build_dag_params()

# Documentação na interface do Airflow (a configuração mínima não tem os campos usados por ETLConfig.doc_md())
DOC_MD = """
### Extração dos pontos do Siagas

**Origem**
- SQL Server: consulta `etl/siagas/sql/siagas.sql`
- Connection: Variable `SIAGAS_CONNECTION`

**Destino**
- GeoParquet na camada bronze: `bronze/siagas/AAAA/MM/DD/siagas.parquet` (substituído se a execução for refeita)
- Ainda não grava em banco (destino futuro: DHT)

**Params de disparo**
- `read_chunksize`: linhas por bloco na leitura da origem (vazio: lê de uma vez).
- `destination_connection`: ainda sem efeito (não há carga em banco).

Documentação completa: `dags/sgb/etl/siagas/README.md`.
"""


@dag(
    dag_id=etl_conf.name,
    schedule=etl_conf.schedule,
    description=etl_conf.description,
    doc_md=DOC_MD,
    tags=etl_conf.tags,
    default_args=default_args,
    params=dag_params,
    # start_date fixo, catchup=False e max_active_runs=1 (padrão de todas as DAGs do sgb)
    **{**dag_defaults, **etl_conf.dagArgs}
)
def siagas_etl():
    # A função fica em functions.py (testável fora do Airflow); aqui vira task. O task_id é o mesmo da versão com
    # PythonOperator, para manter o histórico. O Airflow renderiza os templates de etl_conf (params de disparo).
    extract_from_siagas = task(extract_data_from_siagas, task_id="extract_from_siagas")

    extract_from_siagas(etl_conf)


_dag = siagas_etl()


if __name__ == "__main__":
    _dag.test()
