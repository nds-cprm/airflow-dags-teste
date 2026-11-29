import logging


# from airflow.datasets import Dataset, DatasetAlias
from airflow.decorators import dag
from airflow.models.param import Param
# from airflow.exceptions import AirflowFailException, AirflowSkipException
# from airflow.providers.smtp.operators.smtp import EmailOperator
from pathlib import Path

from sgb.common.airflow.defaults import default_args
from sgb.common.airflow.params import READ_CHUNKSIZE_TEMPLATE, read_chunksize_params
from sgb.etl.geoquimica.common.models import GeoquimicaETLConfig
from sgb.etl.geoquimica.common.tasks.common import extract_bronze_table, sanitize_survey_dataset
from sgb.etl.geoquimica.common.tasks.load import write_postgres
from sgb.etl.geoquimica.common.tasks.analise_quimica import sanitize_assay_dataset


log = logging.getLogger("airflow.task")


def destination_params(etl_conf: GeoquimicaETLConfig) -> dict:
    """Param de disparo manual para escolher a Connection de destino.

    O padrão, calculado no parse da DAG, é destination.connectionName do YAML, se informado; senão, a Connection padrão
    do banco em destination.to (Variable GEOSGB_DGM_CONNECTION ou GEOSGB_DHT_CONNECTION).
    Disparos sem o parâmetro (agendados) usam esse padrão.
    Precisa ser chamada ANTES de connectionName receber o template DESTINATION_CONNECTION.
    """
    destination = etl_conf.destination

    return {
        "destination_connection": Param(
            default=destination.get_connection_name(),
            type="string",
            minLength=1,
            title="Connection de destino",
            description=f"Connection Postgres onde os dados serão gravados (padrão: banco {destination.to.upper()}).",
        )
    }


# Resolvido em tempo de execução, a partir do param do disparo (ver DestinationETL.template_fields)
DESTINATION_CONNECTION = "{{ params.destination_connection }}"

# O banco de destino de cada DAG vem de destination.to no YAML ("dgm" ou "dht")
for file_path in sorted(Path(__file__).parent.glob('inputs/*/analise_quimica_*.yaml')):
    etl_conf = GeoquimicaETLConfig.from_yaml(file_path)

    # Primeiro os params (padrão: valor do YAML ou Variable); depois os templates que os leem na execução.
    # Precedência na execução: valor do disparo > valor do YAML > Variable
    dag_params = {**destination_params(etl_conf), **read_chunksize_params(etl_conf.source.chunksize)}
    etl_conf.destination.connectionName = DESTINATION_CONNECTION
    etl_conf.source.chunksize = READ_CHUNKSIZE_TEMPLATE

    @dag(
        dag_id=etl_conf.name,
        schedule=etl_conf.schedule,
        description=etl_conf.description,
        tags=etl_conf.tags,
        default_args=default_args,
        params=dag_params,
        **etl_conf.dagArgs
    )
    def analise_quimica_etl():
        # Instantiate tasks
        results = extract_bronze_table(etl_conf)
        survey_sanitized = sanitize_survey_dataset(results["dataset"], results["survey_cols"], etl_conf)
        assay_sanitized = sanitize_assay_dataset(results["dataset"], results["assay_cols"], etl_conf)
        write_postgres(survey_sanitized, assay_sanitized, etl_conf)

        
    _dag = analise_quimica_etl()
    globals()[etl_conf.name] = _dag


if __name__ == "__main__":
    globals()[etl_conf.name].test()
