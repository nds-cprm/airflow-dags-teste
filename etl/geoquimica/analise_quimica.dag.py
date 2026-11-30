# from airflow.datasets import Dataset, DatasetAlias
from airflow.decorators import dag
# from airflow.exceptions import AirflowFailException, AirflowSkipException
# from airflow.providers.smtp.operators.smtp import EmailOperator
from pathlib import Path

from sgb.common.airflow.defaults import dag_defaults, default_args
from sgb.etl.geoquimica.common.models import GeoquimicaETLConfig
from sgb.etl.geoquimica.common.tasks.common import extract_bronze_table, sanitize_survey_dataset
from sgb.etl.geoquimica.common.tasks.load import refresh_matviews, write_postgres
from sgb.etl.geoquimica.common.tasks.analise_quimica import sanitize_assay_dataset



# O banco de destino de cada DAG vem de destination.to no YAML ("dgm" ou "dht")
for file_path in sorted(Path(__file__).parent.glob('inputs/*/analise_quimica_*.yaml')):
    etl_conf = GeoquimicaETLConfig.from_yaml(file_path)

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
    def analise_quimica_etl():
        """Geoquímica: análises químicas (uma DAG por YAML). A documentação da DAG vem de etl_conf.doc_md()."""
        results = extract_bronze_table(etl_conf)
        survey_sanitized = sanitize_survey_dataset(results["dataset"], results["survey_cols"], etl_conf)
        assay_sanitized = sanitize_assay_dataset(results["dataset"], results["assay_cols"], etl_conf)
        write_postgres(survey_sanitized, assay_sanitized, etl_conf) >> refresh_matviews(etl_conf)

        
    _dag = analise_quimica_etl()
    globals()[etl_conf.name] = _dag


if __name__ == "__main__":
    globals()[etl_conf.name].test()
