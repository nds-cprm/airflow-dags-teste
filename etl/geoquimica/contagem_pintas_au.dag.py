import logging

from airflow.decorators import dag
# from airflow.exceptions import AirflowFailException, AirflowSkipException
# from airflow.providers.smtp.operators.smtp import EmailOperator
from pathlib import Path

from sgb.common.airflow.defaults import default_args
from sgb.common.airflow.params import DESTINATION_CONNECTION_TEMPLATE, READ_CHUNKSIZE_TEMPLATE, etl_params
from sgb.etl.geoquimica.common.models import GeoquimicaETLConfig
from sgb.etl.geoquimica.common.tasks.common import extract_bronze_table, sanitize_survey_dataset
from sgb.etl.geoquimica.common.tasks.contagem_pintas_au import sanitize_assay_dataset
from sgb.etl.geoquimica.common.tasks.load import write_postgres


log = logging.getLogger("airflow.task")

etl_conf = GeoquimicaETLConfig.from_yaml(Path(__file__).parent.joinpath("inputs/dgm/contagem_pintas_au.yaml"))

# Primeiro os params (padrão: valor do YAML ou Variable); depois os templates que os leem na execução.
# Precedência na execução: valor do disparo > valor do YAML > Variable
dag_params = etl_params(etl_conf.destination.to, etl_conf.destination.connectionName, etl_conf.source.chunksize)
etl_conf.destination.connectionName = DESTINATION_CONNECTION_TEMPLATE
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
def contagem_de_pintas_au_etl():
    """
    Geoquímica: Contagem de Pintas de Au
    """
    results = extract_bronze_table(etl_conf)
    survey_sanitized = sanitize_survey_dataset(results["dataset"], results["survey_cols"], etl_conf)
    assay_sanitized = sanitize_assay_dataset(results["dataset"], results["assay_cols"], etl_conf)
    write_postgres(survey_sanitized, assay_sanitized, etl_conf)

    
_dag = contagem_de_pintas_au_etl()

if __name__ == "__main__":
    _dag.test()
