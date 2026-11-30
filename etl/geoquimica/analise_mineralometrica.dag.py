from airflow.decorators import dag
# from airflow.exceptions import AirflowFailException, AirflowSkipException
# from airflow.providers.smtp.operators.smtp import EmailOperator
from pathlib import Path

from sgb.common.airflow.defaults import dag_defaults, default_args
from sgb.etl.geoquimica.common.models import GeoquimicaETLConfig
from sgb.etl.geoquimica.common.tasks.common import extract_bronze_table, sanitize_survey_dataset
from sgb.etl.geoquimica.common.tasks.analise_mineralometrica import sanitize_weight_dataset, sanitize_assay_dataset
from sgb.etl.geoquimica.common.tasks.load import refresh_matviews, write_postgres


etl_conf = GeoquimicaETLConfig.from_yaml(Path(__file__).parent.joinpath("inputs/dgm/analise_mineralometrica.yaml"))

# Params de disparo (padrão: valor do YAML ou Variable) e templates nos campos de etl_conf.
# Precedência na execução: valor do disparo > valor do YAML > Variable
dag_params = etl_conf.build_dag_params()


@dag(
    dag_id=etl_conf.name,
    schedule=etl_conf.schedule,
    description=etl_conf.description,
    doc_md=etl_conf.doc_md(),  # documentação na interface (origem, destino, params)
    tags=etl_conf.tags,
    default_args=default_args,
    params=dag_params,
    # start_date fixo, catchup=False e max_active_runs=1; o dagArgs do YAML pode sobrescrever
    **{**dag_defaults, **etl_conf.dagArgs}
)
def analise_mineralometrica_etl():
    """Geoquímica: mineralometria (amostras, resultados e pesagem). A documentação da DAG vem de etl_conf.doc_md()."""
    results = extract_bronze_table(etl_conf)
    
    # sample data
    survey_sanitized = sanitize_survey_dataset(results["dataset"], results["survey_cols"], etl_conf)

    # weight data
    weight_sanitized = sanitize_weight_dataset(results["dataset"], results["weight_cols"], etl_conf)
    
    # mineral data
    assay_sanitized = sanitize_assay_dataset(results["dataset"], results["assay_cols"], etl_conf)
    
    # write data
    write_postgres(survey_sanitized, etl=etl_conf, assay_file=assay_sanitized, weight_file=weight_sanitized) >> refresh_matviews(etl_conf)

    
_dag = analise_mineralometrica_etl()


if __name__ == "__main__":
    _dag.test()
