import logging

from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from sgb.common.sqlalchemy.identifiers import qualified_name, split_qualified_name
from sgb.common.utils.medallion import ensure_file_exists
from sgb.etl.geoquimica.common.models import GeoquimicaETLConfig


log = logging.getLogger("airflow.task")


def _keep_survey_samples(df, survey_ids, label):
    """Mantém só os resultados cujas amostras (1º nível do índice) estão na tabela de amostras.

    O sanitize_survey_dataset descarta amostras sem coordenada; os resultados delas também saem, para não violar a
    relação entre as tabelas de resultados e a de amostras.
    """
    sample_ids = df.index.get_level_values(0)
    orphan = ~sample_ids.isin(survey_ids)

    if orphan.any():
        log.warning(
            "%s: descartando %s resultados de %s amostras descartadas (sem coordenada)",
            label, int(orphan.sum()), sample_ids[orphan].nunique(),
        )

    return df[~orphan]


@task()
def write_postgres(survey_file, assay_file, etl: GeoquimicaETLConfig, weight_file=None, survey_chunksize=5000, assay_chunksize=10000, **kwargs):
    import geopandas as gpd
    import pandas as pd
    from sqlalchemy import text


    # Connection de destino definida pela DAG
    conn_name = etl.destination.get_connection_name()
    
    hook = PostgresHook(postgres_conn_id=conn_name)

    survey_df = gpd.read_parquet(ensure_file_exists(survey_file))
    survey_ids = survey_df.index

    # Gravar o parquet no banco de dados
    with hook.get_sqlalchemy_engine().connect() as conn:
        with conn.begin():
            # Truncar tabelas
            log.info("Truncando tabelas...")
            conn.execute(
                text(f"TRUNCATE TABLE {qualified_name(conn, etl.destination.schema, etl.destination.surveyTable.name)} CASCADE;")
            )
            
            # 'to_postgis' não funciona com method. Ver como fazer isso com 'to_sql' tradicional
            log.info("Gravando amostras em %s.%s...", etl.destination.schema, etl.destination.surveyTable.name)
            ( 
            survey_df
                .to_postgis(
                    etl.destination.surveyTable.name, 
                    conn, 
                    if_exists='append', 
                    schema=etl.destination.schema, 
                    index=True, 
                    chunksize=survey_chunksize
                )
            )

            log.info("Gravando análises em %s.%s...", etl.destination.schema, etl.destination.assayTable.name)
            (
            pd.read_parquet(ensure_file_exists(assay_file))
                .pipe(_keep_survey_samples, survey_ids, "Análises")
                .reset_index()
                .rename_axis("id")
                .to_sql(
                    etl.destination.assayTable.name, 
                    conn, 
                    if_exists='append', 
                    schema=etl.destination.schema, 
                    index=False, 
                    chunksize=assay_chunksize, 
                    # method="multi" # https://pandas.pydata.org/docs/user_guide/io.html#io-sql-method
                )
            )

            if weight_file:                 
                log.info("Gravando info de pesagem em %s.%s...", etl.destination.schema, etl.destination.weightTable.name)
                (
                pd.read_parquet(ensure_file_exists(weight_file))
                    .pipe(_keep_survey_samples, survey_ids, "Pesagem")
                    .reset_index()
                    .rename_axis("id")
                    .to_sql(
                        etl.destination.weightTable.name, 
                        conn, 
                        if_exists='append', 
                        schema=etl.destination.schema, 
                        index=False, 
                        chunksize=assay_chunksize, 
                        # method="multi" # https://pandas.pydata.org/docs/user_guide/io.html#io-sql-method
                    )
                )

    log.info("Carga concluída em %s.%s", etl.destination.schema, etl.destination.surveyTable.name)


@task()
def refresh_matviews(etl: GeoquimicaETLConfig, **kwargs):
    """Atualiza as materialized views de destination.matViews, depois da carga (write_postgres).

    Fica numa task separada para que uma falha aqui seja repetida sozinha, sem refazer o TRUNCATE e a carga.
    As views são atualizadas na ordem do YAML (as dependentes por último), todas numa transação: ou todas ficam
    atualizadas, ou nenhuma. Sem matViews no YAML, a task é marcada como skipped.
    """
    from airflow.exceptions import AirflowSkipException
    from sqlalchemy import text

    matviews = list(etl.destination.matViews or ())

    if not matviews:
        raise AirflowSkipException("Nenhuma materialized view em destination.matViews")

    hook = PostgresHook(postgres_conn_id=etl.destination.get_connection_name())

    with hook.get_sqlalchemy_engine().connect() as conn:
        with conn.begin():
            # Sem workers paralelos no REFRESH. SET LOCAL vale só até o fim desta transação (dispensa o RESET)
            conn.execute(text("SET LOCAL max_parallel_workers_per_gather = 0;"))

            for item in matviews:
                # "schema.view" ou só "view" (schema public)
                matview = qualified_name(conn, *split_qualified_name(item, default_schema="public"))

                log.info("Atualizando a materialized view %s...", matview)
                # O REFRESH (sem CONCURRENTLY) reescreve a view e reconstrói os índices: não precisa de REINDEX.
                # As estatísticas não são atualizadas por ele, por isso o ANALYZE.
                conn.execute(text(f"REFRESH MATERIALIZED VIEW {matview};"))
                conn.execute(text(f"ANALYZE {matview};"))

    log.info("%s materialized views atualizadas", len(matviews))