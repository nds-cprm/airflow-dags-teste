import logging

from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from slugify import slugify

from sgb.common.airflow.providers.sql.functions import read_sql_in_chunks
from sgb.common.sqlalchemy.identifiers import qualified_name
from sgb.common.utils.medallion import ensure_file_exists, get_bronze_out_dir, get_run_date, get_silver_out_dir
from sgb.etl.geoquimica.common.utils import export_parquet
from sgb.common.airflow.providers.postgres.functions import get_postgres_table_colums
from sgb.etl.geoquimica.common.models import GeoquimicaETLConfig


log = logging.getLogger("airflow.task")


@task(multiple_outputs=True)
def extract_bronze_table(etl: GeoquimicaETLConfig, **kwargs):
    import pandas as pd

    # Leitura do banco
    # connectionName do YAML ou, sem ele, a Variable GEOQUIMICA_CONNECTION
    conn_name = etl.source.get_connection_name()
    log.info("Connection de origem: %s", conn_name)
    hook = PostgresHook(postgres_conn_id=conn_name)

    # src table
    src_schema = etl.source.schema
    src_table = etl.source.table
    src_pk = etl.source.primaryKeyColumn

    try:

        log.info("Extraindo dados da tabela %s.%s", src_schema, src_table)
        engine = hook.get_sqlalchemy_engine()
        sql = f"SELECT * FROM {qualified_name(engine, src_schema, src_table)}"
        chunksize = etl.source.get_chunksize()

        if chunksize:
            log.info("Leitura em blocos de %s linhas", chunksize)

            with engine.connect() as conn:
                sample_df = read_sql_in_chunks(pd.read_sql, sql, conn, chunksize, index_col=src_pk)

        else:
            sample_df = hook.get_pandas_df(sql, index_col=src_pk)

        # Sanitizar colunas, para não inserir valores fora de padrão na DDL do banco (acentos, caracteres especiais, etc)
        sample_df = sample_df.rename(columns=lambda col: slugify(col, separator="_"))
        
    except Exception:
        log.exception("Falha ao extrair a tabela %s.%s", src_schema, src_table)
        raise

    if sample_df.empty:
        raise AirflowFailException("Esta tabela está vazia. Abortando...")
    if not sample_df.index.is_unique:
        raise AirflowFailException(f"Esta tabela não possui identifcador único de registro no campo <{src_pk}>")

    dataset = export_parquet(sample_df, get_bronze_out_dir(etl.name, get_run_date(kwargs)), f"{src_schema}_{src_table}.parquet")

    # recuperar colunas das tabelas de destino (Connection definida pela DAG)
    hook = PostgresHook(postgres_conn_id=etl.destination.get_connection_name())

    # dst table
    dst_schema = etl.destination.schema
    dst_table = etl.destination.surveyTable.name
    dst_excluded = etl.destination.assayTable.excludedColumns

    # columns
    survey_cols = get_postgres_table_colums(hook, dst_schema, dst_table) 
    weight_columns = etl.source.weightColumns or []
    assay_cols = tuple(filter(lambda col: col not in list(survey_cols) + list(dst_excluded) + list(set(weight_columns)), sample_df.columns))

    return {
        "dataset": dataset,
        "survey_cols": survey_cols,
        "weight_cols": weight_columns,
        "assay_cols": assay_cols
    }


@task()
def sanitize_survey_dataset(dataset, survey_cols, etl: GeoquimicaETLConfig, **kwargs):
    import geopandas as gpd
    import pandas as pd

    # Ler dados bronze
    df = pd.read_parquet(ensure_file_exists(dataset))

    # Tratamento de dados de amostras
    # 1- Transformar dataframe em geodataframe
    survey_df = gpd.GeoDataFrame(
        df.filter(survey_cols)
            .apply(lambda col: col.replace("", None))
            .rename(columns=lambda col: slugify(col, separator="_"))    
            .assign(
                # forçar duplicata como booleano
                duplicata=lambda df: df.duplicata.fillna("não").str.match("(sim|1)", case=False)
            ),
        geometry=gpd.points_from_xy(
            df[etl.source.geometryColumn.xColumn], 
            df[etl.source.geometryColumn.yColumn], 
            crs=etl.source.geometryColumn.srid
        )
    )

    # Consertar campos de timestamp
    for ts_col in etl.source.timestampColumn:
        if ts_col.name in survey_df.columns:
            data_analise_ser = pd.to_datetime(survey_df[ts_col.name], format=ts_col.format, errors='coerce')

            # Datas preenchidas na origem que não seguem o formato do YAML viram vazias (NaT): registra no log
            original = survey_df[ts_col.name]
            invalid_dates = data_analise_ser.isna() & original.notna() & (original.astype(str).str.strip() != "")

            if invalid_dates.any():
                log.warning(
                    "Coluna %s: %s de %s datas não seguem o formato %r e ficaram vazias. Exemplos de valores: %s. "
                    "ObjectIDs (até 10): %s",
                    ts_col.name, int(invalid_dates.sum()), int(original.notna().sum()), ts_col.format,
                    original[invalid_dates].astype(str).unique()[:5].tolist(),
                    survey_df.index[invalid_dates][:10].tolist(),
                )

            # Tratamento de datas inválidas
            # date_invalid_idx = (
            #     survey_df[[src_ts_field]]
            #         .join(
            #             data_analise_ser,
            #             rsuffix='_converted'
            #         )
            #         .loc[
            #             lambda df:df.data_de_analise_converted.isna()
            #         ].index
            # )
            
            # if not date_invalid_idx.empty:
            #     out_date_invalid_file = create_filename(src_schema, src_table_name, "parquet", table_item, suffix="survey_date_invalid")
            #     survey_df.loc[date_invalid_idx].to_parquet(out_date_invalid_file, index=True)
            
            survey_df[ts_col.name] = data_analise_ser
    
    # ObjectID tem que ser único
    if not survey_df.index.is_unique:
        raise AirflowFailException(f"ObjectID precisa ser único: {survey_df[survey_df.index.duplicated()].index.tolist()}")

    # Amostras sem coordenada: descartadas e registradas no log. Coordenada vazia na origem vira POINT (NaN NaN)
    # (nem nulo, nem vazio), por isso a checagem também olha x/y.
    geometry = survey_df.geometry
    without_coordinates = geometry.isna() | geometry.is_empty | geometry.x.isna() | geometry.y.isna()

    if without_coordinates.any():
        dropped_ids = survey_df.index[without_coordinates].tolist()
        log.warning(
            "Descartando %s de %s amostras sem coordenada (%s/%s vazios). ObjectIDs: %s",
            len(dropped_ids), len(survey_df),
            etl.source.geometryColumn.xColumn, etl.source.geometryColumn.yColumn,
            dropped_ids,
        )
        survey_df = survey_df[~without_coordinates]

    if survey_df.empty:
        raise AirflowFailException("Nenhuma amostra com coordenada válida. Abortando...")

    return export_parquet(
        survey_df, 
        get_silver_out_dir(etl.name), 
        f"{etl.destination.schema}_{etl.destination.surveyTable.name}.parquet"
    )
