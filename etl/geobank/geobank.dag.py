import logging

from airflow.datasets import Dataset, DatasetAlias
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException #, AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
# from airflow.providers.smtp.operators.smtp import EmailOperator
from pathlib import Path
import yaml

from sgb.common.airflow.defaults import default_args
from sgb.common.airflow.providers.oracle.engine import get_oracle_engine
from sgb.common.airflow.settings import (
    DESTINATION_DATABASES, get_default_srid, get_destination_connection, get_feature_id_field_name,
    get_geobank_connection, get_geometry_field_name, get_read_chunksize, parse_chunksize,
)
from sgb.common.airflow.params import (
    DESTINATION_CONNECTION_TEMPLATE, READ_CHUNKSIZE_TEMPLATE, etl_params,
)
from sgb.common.airflow.providers.sql.functions import read_sql_in_chunks
from sgb.common.utils.medallion import ensure_file_exists, get_bronze_out_dir, get_silver_out_dir


log = logging.getLogger("airflow.task")


REQUIRED_KEYS = ("name", "source", "destination")


def load_geobank_config(config_file):
    """Lê o YAML de datasets do Geobank e valida as chaves obrigatórias."""
    with open(config_file, "r") as f:
        datasets = (yaml.safe_load(f) or {}).get("datasets") or []

    for item in datasets:
        missing = [key for key in REQUIRED_KEYS if key not in item]
        assert not missing, f"Dataset do Geobank sem as chaves {missing}: {item}"

        for part in ("source", "destination"):
            assert {"schema", "table"} <= set(item[part]), f"'{part}' precisa de schema e table: {item}"

        parse_chunksize(item["source"].get("chunksize"), f"source.chunksize de {item['name']}")  # valida o YAML

        to = item["destination"].get("to")
        assert to in DESTINATION_DATABASES, f"destination.to de {item['name']} deve ser um de {DESTINATION_DATABASES}, recebido: {to!r}"

    return datasets


for config in load_geobank_config(Path(__file__).parent / "geobank.yaml"):
    dag_id = config["name"]
    dag_args = {k: config[k] for k in ("description", "tags") if config.get(k)}
    schedule = config.get("schedule")

    # Padrão dos params: valor do YAML ou Variable. Precedência na execução: disparo > YAML > Variable
    dag_params = etl_params(
        config["destination"]["to"], config["destination"].get("connectionName"), config["source"].get("chunksize"),
    )

    @dag(
        dag_id=dag_id,
        schedule=schedule,
        default_args=default_args,
        params=dag_params,
        **dag_args
    )
    def geobank_etl():
        """
        _summary_
        """
        null_byte_str = "\x00"
        alias = DatasetAlias("geobank")

        @task
        def extract_sde_feature_classes(schema, table, chunksize=None, **kwargs):
            """
            _summary_

            Args:
                connection (_type_): _description_
                schema (_type_): _description_
                table (_type_): _description_

            Returns:
                path with a parquet file with checksum (?)
            """
            import geopandas as gpd
            from sqlalchemy import MetaData

            from sgb.common.sqlalchemy.sde import STGeometry, SDETable

            conn_name = get_geobank_connection()

            # SQLAlchemy 1.4 não suporta oracle+oracledb: o ajuste de compatibilidade fica em get_oracle_engine
            src_engine = get_oracle_engine(conn_name)

            # Puxar dados do Oracle, já convertidos para WKB
            try:
                log.info("Fazendo a reflexão da tabela no Oracle <%s.%s>...", schema, table)
                src_metadata = MetaData(schema=schema)
                src_table = SDETable(table, src_metadata, autoload_with=src_engine)
                log.info("Tabela refletida com sucesso")

            except Exception as e:
                logging.error("Não foi possível refletir a tabela <%s.%s>: %s", schema, table, str(e))
                raise e
            
            # Metadados da tabela
            src_pk_col = src_table.sde.rowid_name
            src_geom_col = src_table.geometry_columns[0] # Vai pegar a primeira

            # Oracle para geopandas
            dst_pk_name = get_feature_id_field_name()
            dst_geom_name = get_geometry_field_name()

            read_kwargs = {"geom_col": src_geom_col.name, "crs": src_geom_col.type.srid}
            # chunksize chega renderizado do param read_chunksize; sem ele, vale a Variable
            chunksize = get_read_chunksize() if chunksize is None else parse_chunksize(chunksize, "param read_chunksize")

            with src_engine.connect() as conn:
                logging.info("Carregando dados do Oracle em GeoDataFrame...")

                if chunksize:
                    logging.info("Leitura em blocos de %s linhas", chunksize)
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
                    logging.info("Detectado MULTI: Forçar a conversão de SingleParts para MultiParts usando a função collect do GeoPandas")
                    
                    geodata[dst_geom_name] = geodata[dst_geom_name].apply(
                        lambda geom: gpd.tools.collect([geom], multi=True)
                    )

                logging.info("Dados carregados em GeoDataFrame")

            # Gravar em parquet 
            dataset_name = f"geobank_{schema}_{table}"
            out_parquet = get_bronze_out_dir(dataset_name) / f"{dataset_name}.parquet"

            try:
                logging.info("Exportando para GeoParquet...")
                out_parquet.parent.mkdir(parents=True, exist_ok=True)
                geodata.to_parquet(out_parquet , index=True)
                logging.info("Exportação concluída")

            except Exception as e:
                logging.warning("Problema na exportação do GeoParquet: %s", str(e))
                raise e

            return out_parquet.as_posix()
            

        @task(multiple_outputs=True)
        def analyze_dataset(dataset, **kwargs):
            """_summary_

            Args:
                dataset (_type_): _description_

            Returns:
                _type_: _description_
            """
            import geopandas as gpd
            from pyproj.crs import CRS

            geodata = gpd.read_parquet(ensure_file_exists(dataset))
            geom_col = geodata.active_geometry_name
            
            # Checar chaves primárias duplicadas
            fid_is_duplicated = not geodata.index.is_unique
            logging.info("Checando duplicidade de FIDs: %s", fid_is_duplicated)
            assert not fid_is_duplicated, "O dataset contém FIDs duplicados. Abortar tarefa!"
            
            # Checar tipo de geometria
            logging.info("Tipo de geometria identificada: %s", ",".join(set(geodata[geom_col].geom_type.tolist())))
            
            # checar projeção do dado de origem
            src_crs = geodata[geom_col].crs
            dst_crs = CRS.from_epsg(get_default_srid())
            crs_is_different = src_crs != dst_crs
            
            logging.info("SRID de origem: %s", src_crs.to_epsg())

            if crs_is_different:
                logging.warning(
                    "o SRID de destino <%s> é diferente do SRID de origem <%s>. O dataset será reprojetado para o SRID de destino", 
                    dst_crs.to_epsg(), 
                    src_crs.to_epsg()
                )

            # checar estruturas de geometria
            has_empty_geometry = bool(geodata[geom_col].is_empty.any())
            logging.info("Há ocorrência de geometrias vazias? %s", has_empty_geometry)

            has_invalid_geometry = not geodata[geom_col].is_valid.all()
            logging.info("Há ocorrência de geometrias inválidas? %s", has_invalid_geometry)

            # Verificar ocorrência de Nullbytes em atrbutos
            has_null_byte_str = False

            for col in geodata.select_dtypes(include="object").columns:
                col_has_null_byte_str = bool(geodata[col].str.contains(null_byte_str, regex=False, na=False).any())

                if col_has_null_byte_str:
                    logging.warning("A coluna <%s> contém Null Bytes <\x00> na cadeia de caracteres.", col)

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
                logging.warning("Removendo null bytes <%s> das colunas de texto...", null_byte_str)
                str_cols = geodata.select_dtypes(include="object").columns
                geodata[str_cols] = geodata[str_cols].apply(lambda x: x.str.replace(null_byte_str, "", regex=False))
            
            # Tratamento de CRS
            if crs_is_different:            
                epsg = get_default_srid()
                logging.warning("Reprojetando o dataset para o CRS %s.", epsg) 
                geodata.to_crs(epsg=epsg, inplace=True)
            
            # Geometrias vazias
            if has_empty_geometry:
                logging.warning("O dataset possui geometrias vazias: O banco de dados de destino não pode possuir restrição de NOT NULL")

            # Geometrias inválidas (GEOS/Shapely)
            if has_invalid_geometry:
                geom_col = geodata.active_geometry_name                        
                geometry_invalid_reason = geodata[~geodata[geom_col].is_valid][geom_col].is_valid_reason()

                logging.warning("O dataset possui %s registros com geometrias inválidas.", geometry_invalid_reason.size)
                geometry_invalid_reason.to_file(out_gpkg, driver='GPKG', index=True, layer="invalid")

                if auto_repair_geometry:
                    # https://shapely.readthedocs.io/en/latest/reference/shapely.make_valid.html
                    logging.info("A auto-correção será realizada pelo métdodo '%s'", auto_repair_method)
                    
                    geodata[geom_col] = geodata[geom_col].make_valid(method=auto_repair_method)
                    repaired_geometry_invalid_reason = geodata[~geodata[geom_col].is_valid][geom_col].is_valid_reason()

                    logging.info("Após a auto-correção, o dataset possui %s registros com geometrias inválidas", repaired_geometry_invalid_reason.size)
                    repaired_geometry_invalid_reason.to_file(out_gpkg, driver='GPKG', index=True, layer="invalid_after_autorepair")

                else:
                    logging.warning(
                        "A auto-correção está desativada",
                        auto_repair_geometry
                    )            
            
            logging.info("Salvando dados reparados em GeoPackage...")
            geodata.to_file(out_gpkg, driver='GPKG', index=True, layer="valid")
            
            return out_gpkg.as_posix()
        

        @task(outlets=[alias])
        def write_postgres(dataset, table, schema="public", connection=None, to="dgm", **kwargs):
            # write tables, vaccum and reindex
            import geopandas as gpd
            from datetime import datetime
            from sqlalchemy import text

            # I/O 
            geodata = gpd.read_file(ensure_file_exists(dataset), driver="GPKG", layer="valid")

            # postgres
            # connection chega renderizado do param destination_connection; sem ele, vale a Connection padrão de `to`
            conn_name = connection or get_destination_connection(to)
            assert "{{" not in conn_name, f"Template de Connection não renderizado: {conn_name}"
            hook = PostgresHook(postgres_conn_id=conn_name)
            conn = hook.get_connection(conn_name)

            # write postgres: TRUNCATE + carga + ANALYZE na mesma transação.
            # Se a carga falhar, o rollback preserva os dados anteriores.
            with hook.get_sqlalchemy_engine().connect() as c:
                with c.begin():
                    c.execute(text(f"TRUNCATE TABLE {schema}.{table};"))

                    geodata.to_postgis(
                        table,
                        c,
                        schema=schema,
                        if_exists="append",
                        index=True,
                        index_label="fid",
                        chunksize=5000
                    )

                    c.execute(text(f"ANALYZE {schema}.{table};"))

            # Dataset event: só é registrado após a carga concluída com sucesso
            outlet_events = kwargs["outlet_events"]
            outlet_events[alias].add(
                Dataset(f"postgres://{conn.host}:{conn.port}/{conn.schema}/{schema}/{table}"),
                extra={
                    "rows_inserted": geodata.index.size,
                    "updated_at": datetime.now().isoformat()
                }
            )

        # call tasks - Add values from dict here
        # TODO: Check if this key exists and raise exception on dag analysis
        src_schema, src_table = config["source"]["schema"], config["source"]["table"]
        dst_schema, dst_table = config["destination"]["schema"], config["destination"]["table"]

        dataset = extract_sde_feature_classes(src_schema, src_table, chunksize=READ_CHUNKSIZE_TEMPLATE)
        results = analyze_dataset(dataset)
        cleaned_dataset = clean_dataset(results['dataset'], results['analysis_results'])    
        write_postgres(
            cleaned_dataset, schema=dst_schema, table=dst_table,
            connection=DESTINATION_CONNECTION_TEMPLATE, to=config["destination"]["to"],
        )

    # call dag
    globals()[dag_id] = geobank_etl()


# if __name__ == '__main__':
#     #_dag.test()
#     pass
