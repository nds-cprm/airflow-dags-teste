import logging

from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from sgb.common.settings import get_geoquimica_dst_connection
from sgb.common.medallion import ensure_file_exists
from sgb.geoquimica.common.models import GeoquimicaETLConfig


log = logging.getLogger("airflow.task")


@task()
def write_postgres(survey_file, assay_file, etl: GeoquimicaETLConfig, weight_file=None, survey_chunksize=5000, assay_chunksize=10000, **kwargs):
    import geopandas as gpd
    import pandas as pd
    from sqlalchemy import text


    conn_name = get_geoquimica_dst_connection(etl.destination.connectionName) 
    
    hook = PostgresHook(postgres_conn_id=conn_name)

    # Gravar o parquet no banco de dados
    with hook.get_sqlalchemy_engine().connect() as conn:
        with conn.begin():
            # Truncar tabelas
            logging.info("Truncando tabelas...")
            conn.execute(
                text('TRUNCATE TABLE %s.%s CASCADE;' % (etl.destination.schema, etl.destination.surveyTable.name))
            )
            
            # 'to_postgis' não funciona com method. Ver como fazer isso com 'to_sql' tradicional
            logging.info("Gravando amostras em %s.%s..." % (etl.destination.schema, etl.destination.surveyTable.name))
            ( 
            gpd.read_parquet(ensure_file_exists(survey_file))
                .to_postgis(
                    etl.destination.surveyTable.name, 
                    conn, 
                    if_exists='append', 
                    schema=etl.destination.schema, 
                    index=True, 
                    chunksize=survey_chunksize
                )
            )

            logging.info("Gravando análises em %s.%s..." % (etl.destination.schema, etl.destination.assayTable.name))
            (
            pd.read_parquet(ensure_file_exists(assay_file))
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
                logging.info("Gravando info de pesagem em %s.%s..." % (etl.destination.schema, etl.destination.weightTable.name))
                (
                pd.read_parquet(ensure_file_exists(weight_file))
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

        # Refresh MatView ()
        with conn.begin():
            log.info("Atualizando MatViews...")
            
            for item in etl.destination.matViews or ():
                try:
                    schema, matview = item.split(".")
                except:
                    schema = "public"
                    matview = item
                
                conn.execute(text("SET max_parallel_workers_per_gather = 0;"))
                conn.execute(text(f'REFRESH MATERIALIZED VIEW {schema}.{matview};'))            
                conn.execute(text("RESET max_parallel_workers_per_gather;"))
                conn.execute(text(f"REINDEX TABLE {schema}.{matview};"))            
                conn.execute(text(f"ANALYZE {schema}.{matview};"))
            
        log.info("Finalizado!")