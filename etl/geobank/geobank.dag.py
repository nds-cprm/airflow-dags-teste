import logging

from airflow.datasets import Dataset, DatasetAlias
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException #, AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
# from airflow.providers.smtp.operators.smtp import EmailOperator
from pathlib import Path

from sgb.common.airflow.defaults import dag_defaults, default_args
from sgb.common.airflow.providers.oracle.engine import get_oracle_engine
from sgb.common.airflow.providers.postgres.functions import postgres_dataset_uri
from sgb.common.airflow.settings import (
    get_default_srid, get_feature_id_field_name, get_geometry_field_name,
)
from sgb.common.airflow.providers.sql.functions import read_sql_in_chunks
from sgb.common.sqlalchemy.identifiers import qualified_name
from sgb.common.utils.medallion import ensure_file_exists, get_bronze_out_dir, get_run_date, get_silver_out_dir
from sgb.etl.geobank.models import GeobankETLConfig


log = logging.getLogger("airflow.task")


# Um YAML por dataset em inputs/<pasta>/ (a pasta é livre; o banco de destino vem de destination.to)
for file_path in sorted(Path(__file__).parent.glob("inputs/*/*.yaml")):
    etl_conf = GeobankETLConfig.from_yaml(file_path)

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
    def geobank_etl():
        """Geobank: cópia de uma feature class do Oracle/ArcSDE para o Postgres (uma DAG por YAML em inputs/).
        A documentação da DAG vem de etl_conf.doc_md()."""
        null_byte_str = "\x00"
        alias = DatasetAlias("geobank")

        @task
        def extract_sde_feature_classes(etl: GeobankETLConfig, **kwargs):
            """Lê a feature class de origem (etl.source) do Oracle e grava um GeoParquet na camada bronze.

            Returns:
                caminho do GeoParquet
            """
            schema, table = etl.source.schema, etl.source.table
            import geopandas as gpd
            from sqlalchemy import MetaData

            from sgb.common.sqlalchemy.sde import STGeometry, SDETable

            # connectionName do YAML ou, sem ele, a Variable GEOBANK_CONNECTION
            conn_name = etl.source.get_connection_name()
            log.info("Connection de origem: %s", conn_name)

            # SQLAlchemy 1.4 não suporta oracle+oracledb: o ajuste de compatibilidade fica em get_oracle_engine
            src_engine = get_oracle_engine(conn_name)

            # Puxar dados do Oracle, já convertidos para WKB
            try:
                log.info("Fazendo a reflexão da tabela no Oracle <%s.%s>...", schema, table)
                src_metadata = MetaData(schema=schema)
                src_table = SDETable(table, src_metadata, autoload_with=src_engine)
                log.info("Tabela refletida com sucesso")

            except Exception:
                log.exception("Não foi possível refletir a tabela <%s.%s>", schema, table)
                raise
            
            # Metadados da tabela
            src_pk_col = src_table.sde.rowid_name
            src_geom_col = src_table.geometry_columns[0] # Vai pegar a primeira

            # Oracle para geopandas
            dst_pk_name = get_feature_id_field_name()
            dst_geom_name = get_geometry_field_name()

            read_kwargs = {"geom_col": src_geom_col.name, "crs": src_geom_col.type.srid}
            # chunksize já renderizado do param read_chunksize (ver build_dag_params)
            chunksize = etl.source.get_chunksize()

            with src_engine.connect() as conn:
                log.info("Carregando dados do Oracle em GeoDataFrame...")

                if chunksize:
                    log.info("Leitura em blocos de %s linhas", chunksize)
                    geodata = read_sql_in_chunks(gpd.read_postgis, str(src_table.select()), conn, chunksize, **read_kwargs)

                else:
                    geodata = gpd.read_postgis(str(src_table.select()), conn, **read_kwargs)

                geodata = (
                    geodata
                    .rename_geometry(dst_geom_name)
                    .rename(columns={src_pk_col: dst_pk_name})
                    .set_index(dst_pk_name)
                )

                if "MULTI" in src_geom_col.type.geometry_type.upper():
                    log.info("Detectado MULTI: Forçar a conversão de SingleParts para MultiParts usando a função collect do GeoPandas")
                    
                    geodata[dst_geom_name] = geodata[dst_geom_name].apply(
                        lambda geom: gpd.tools.collect([geom], multi=True)
                    )

                log.info("Dados carregados em GeoDataFrame")

            # Gravar em parquet 
            dataset_name = f"geobank_{schema}_{table}"
            out_parquet = get_bronze_out_dir(dataset_name, get_run_date(kwargs)) / f"{dataset_name}.parquet"

            try:
                log.info("Exportando para GeoParquet...")
                out_parquet.parent.mkdir(parents=True, exist_ok=True)
                geodata.to_parquet(out_parquet , index=True)
                log.info("Exportação concluída")

            except Exception:
                log.exception("Problema na exportação do GeoParquet %s", out_parquet)
                raise

            return out_parquet.as_posix()
            

        @task(multiple_outputs=True)
        def analyze_dataset(dataset, **kwargs):
            """Analisa o GeoParquet do bronze, sem alterá-lo: falha se houver FIDs duplicados e verifica CRS diferente do
            GEOSGB_DEFAULT_SRID, geometrias vazias ou inválidas e null bytes (\\x00) nas colunas de texto.

            Returns:
                dataset: o mesmo caminho recebido.
                analysis_results: flags has_null_byte_str, crs_is_different, has_empty_geometry e has_invalid_geometry,
                    usadas por clean_dataset.
            """
            import geopandas as gpd
            from pyproj.crs import CRS

            geodata = gpd.read_parquet(ensure_file_exists(dataset))
            geom_col = geodata.active_geometry_name
            
            # Checar chaves primárias duplicadas
            fid_is_duplicated = not geodata.index.is_unique
            log.info("Checando duplicidade de FIDs: %s", fid_is_duplicated)
            if fid_is_duplicated:
                raise AirflowFailException("O dataset contém FIDs duplicados. Abortar tarefa!")
            
            # Checar tipo de geometria
            log.info("Tipo de geometria identificada: %s", ",".join(set(geodata[geom_col].geom_type.tolist())))
            
            # checar projeção do dado de origem
            src_crs = geodata[geom_col].crs
            dst_crs = CRS.from_epsg(get_default_srid())
            crs_is_different = src_crs != dst_crs
            
            log.info("SRID de origem: %s", src_crs.to_epsg())

            if crs_is_different:
                log.warning(
                    "o SRID de destino <%s> é diferente do SRID de origem <%s>. O dataset será reprojetado para o SRID de destino", 
                    dst_crs.to_epsg(), 
                    src_crs.to_epsg()
                )

            # checar estruturas de geometria
            has_empty_geometry = bool(geodata[geom_col].is_empty.any())
            log.info("Há ocorrência de geometrias vazias? %s", has_empty_geometry)

            has_invalid_geometry = not geodata[geom_col].is_valid.all()
            log.info("Há ocorrência de geometrias inválidas? %s", has_invalid_geometry)

            # Verificar ocorrência de Nullbytes em atrbutos
            has_null_byte_str = False

            for col in geodata.select_dtypes(include="object").columns:
                col_has_null_byte_str = bool(geodata[col].str.contains(null_byte_str, regex=False, na=False).any())

                if col_has_null_byte_str:
                    log.warning("A coluna <%s> contém Null Bytes (\\x00) na cadeia de caracteres.", col)

                # Acumula entre colunas: basta uma coluna com null byte
                has_null_byte_str = has_null_byte_str or col_has_null_byte_str
            
            return {
                "dataset": dataset,
                "analysis_results": {
                    "has_null_byte_str": has_null_byte_str, 
                    "crs_is_different": crs_is_different, 
                    "has_empty_geometry": has_empty_geometry,
                    "has_invalid_geometry": has_invalid_geometry
                }
            }


        @task
        def clean_dataset(dataset, analysis_results, auto_repair_geometry=True, auto_repair_method="linework", **kwargs):
            """Corrige o que analyze_dataset apontou e grava o resultado num GeoPackage da camada silver.

            Remove null bytes, reprojeta para GEOSGB_DEFAULT_SRID e, com auto_repair_geometry, corrige geometrias
            inválidas com make_valid (método auto_repair_method). Camadas do GeoPackage: "valid" (dados tratados),
            "invalid" e "invalid_after_autorepair" (motivos das geometrias inválidas, antes e depois da correção).

            Returns:
                caminho do GeoPackage.
            """
            import geopandas as gpd

            # I/O
            in_parquet = Path(dataset)
            out_gpkg = get_silver_out_dir(in_parquet.stem) / f"{in_parquet.stem}.gpkg"

            # analysis results
            has_null_byte_str = analysis_results.get("has_null_byte_str", False)
            crs_is_different = analysis_results.get("crs_is_different", False)
            has_empty_geometry = analysis_results.get("has_empty_geometry", False)
            has_invalid_geometry = analysis_results.get("has_invalid_geometry", False)

            # Load data
            geodata = gpd.read_parquet(ensure_file_exists(in_parquet))

            # Tratamento de Null Bytes
            if has_null_byte_str: 
                log.warning("Removendo null bytes (%r) das colunas de texto...", null_byte_str)
                str_cols = geodata.select_dtypes(include="object").columns
                geodata[str_cols] = geodata[str_cols].apply(lambda x: x.str.replace(null_byte_str, "", regex=False))
            
            # Tratamento de CRS
            if crs_is_different:            
                epsg = get_default_srid()
                log.warning("Reprojetando o dataset para o CRS %s.", epsg) 
                geodata.to_crs(epsg=epsg, inplace=True)
            
            # Geometrias vazias
            if has_empty_geometry:
                log.warning("O dataset possui geometrias vazias: O banco de dados de destino não pode possuir restrição de NOT NULL")

            # Geometrias inválidas (GEOS/Shapely)
            if has_invalid_geometry:
                geom_col = geodata.active_geometry_name                        
                geometry_invalid_reason = geodata[~geodata[geom_col].is_valid][geom_col].is_valid_reason()

                log.warning("O dataset possui %s registros com geometrias inválidas.", geometry_invalid_reason.size)
                geometry_invalid_reason.to_file(out_gpkg, driver='GPKG', index=True, layer="invalid")

                if auto_repair_geometry:
                    # https://shapely.readthedocs.io/en/latest/reference/shapely.make_valid.html
                    log.info("A auto-correção será realizada pelo métdodo '%s'", auto_repair_method)
                    
                    geodata[geom_col] = geodata[geom_col].make_valid(method=auto_repair_method)
                    repaired_geometry_invalid_reason = geodata[~geodata[geom_col].is_valid][geom_col].is_valid_reason()

                    log.info("Após a auto-correção, o dataset possui %s registros com geometrias inválidas", repaired_geometry_invalid_reason.size)
                    repaired_geometry_invalid_reason.to_file(out_gpkg, driver='GPKG', index=True, layer="invalid_after_autorepair")

                else:
                    log.warning(
                        "A auto-correção está desativada (auto_repair_geometry=%s): as geometrias inválidas serão gravadas como estão",
                        auto_repair_geometry
                    )            
            
            log.info("Salvando dados reparados em GeoPackage...")
            geodata.to_file(out_gpkg, driver='GPKG', index=True, layer="valid")
            
            return out_gpkg.as_posix()
        

        @task(outlets=[alias])
        def write_postgres(dataset, etl: GeobankETLConfig, **kwargs):
            """Carga total da camada "valid" do GeoPackage na tabela de destino (etl.destination): TRUNCATE, insert e
            ANALYZE numa transação. Ao concluir, registra um evento de Dataset (alias "geobank") com o número de linhas."""
            import geopandas as gpd
            from datetime import datetime
            from sqlalchemy import text

            # I/O 
            geodata = gpd.read_file(ensure_file_exists(dataset), driver="GPKG", layer="valid")

            # postgres
            # Destino: etl.destination, com a Connection já renderizada do param destination_connection
            schema, table = etl.destination.schema, etl.destination.table
            conn_name = etl.destination.get_connection_name()
            hook = PostgresHook(postgres_conn_id=conn_name)
            conn = hook.get_connection(conn_name)

            # write postgres: TRUNCATE + carga + ANALYZE na mesma transação.
            # Se a carga falhar, o rollback preserva os dados anteriores.
            with hook.get_sqlalchemy_engine().connect() as c:
                with c.begin():
                    dst_table = qualified_name(c, schema, table)
                    c.execute(text(f"TRUNCATE TABLE {dst_table};"))

                    geodata.to_postgis(
                        table,
                        c,
                        schema=schema,
                        if_exists="append",
                        index=True,
                        index_label="fid",
                        chunksize=5000
                    )

                    c.execute(text(f"ANALYZE {dst_table};"))

            # Dataset event: só é registrado após a carga concluída com sucesso
            outlet_events = kwargs["outlet_events"]
            outlet_events[alias].add(
                Dataset(postgres_dataset_uri(conn, schema, table)),
                extra={
                    "rows_inserted": geodata.index.size,
                    "updated_at": datetime.now().isoformat()
                }
            )

        # As tasks recebem etl_conf; o Airflow renderiza os templates de source/destination na execução
        dataset = extract_sde_feature_classes(etl_conf)
        results = analyze_dataset(dataset)
        cleaned_dataset = clean_dataset(results['dataset'], results['analysis_results'])
        write_postgres(cleaned_dataset, etl_conf)

    # call dag
    globals()[etl_conf.name] = geobank_etl()


# if __name__ == '__main__':
#     #_dag.test()
#     pass
