import hashlib
import io
import logging

from pathlib import Path

from sgb.common.airflow.providers.sql.functions import read_sql_in_chunks
from sgb.common.airflow.models import ETLConfig
from sgb.common.airflow.settings import get_siagas_connection
from sgb.common.utils.medallion import atomic_output, get_bronze_out_dir, get_run_date, get_silver_out_dir

# geopandas, pandas e o MsSqlHook (que carrega o pymssql) são importados dentro das funções: este módulo é importado
# pelo siagas.dag.py, e esses pacotes pesariam em cada parse da DAG.


log = logging.getLogger("airflow.task")

BASE = Path(__file__).parent


# Função auxiliar para instanciar hook do SQLServer
def _get_mssql_hook():
    from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

    conn_id = get_siagas_connection()
    hook = MsSqlHook(mssql_conn_id=conn_id)

    return hook

# função auxiliar para calcular hash de arquivo
def calc_hash(in_file, algorithm="md5", chunksize=8192):
    Hash = getattr(hashlib, algorithm)
    _hash = Hash()

    with open(in_file, "rb") as f:
        for chunk in iter(lambda: f.read(chunksize), b""):
            _hash.update(chunk)
    
    return f"{algorithm}:{_hash.hexdigest()}"


def extract_data_from_siagas(etl: ETLConfig, **kwargs):
    import geopandas as gpd
    import pandas as pd

    hook = _get_mssql_hook()
    dataset_name = "siagas"

    out_dir = get_bronze_out_dir(dataset_name, get_run_date(kwargs))
    log.info("Os dados serão escritos no diretório %s", out_dir.absolute().as_posix())

    # Consulta ap SIAGAS
    with open(BASE / "sql/siagas.sql", "r") as f:
        sql_query = f.read()

    log.info("Buscando tabela principal...")

    category_columns = [
        "geocodigo_municipio", "nome_municipio", "uf", "sureg", "natureza_ponto", 
        "tipo_situacao", "uso_agua", "aquifero", "status_rimas"
    ]
    
    dtype = {col: "category" for col in category_columns}
    # chunksize já renderizado do param read_chunksize (ver ETLConfig.build_dag_params)
    chunksize = etl.source.get_chunksize()

    if chunksize:
        log.info("Leitura em blocos de %s linhas", chunksize)

        with hook.get_sqlalchemy_engine().connect() as conn:
            data = read_sql_in_chunks(pd.read_sql, sql_query, conn, chunksize, dtype=dtype)

    else:
        data = hook.get_pandas_df(sql_query, dtype=dtype)

    geodata = (
        data
            .rename(lambda val: val.lower(), axis="columns") # Forçar para minúsculas
            .set_index("idt_ponto")                          # TODO: VER QUESTão do nome do FID
    )
    log.info("Tabela principal baixada, agora converter para GeoDataFrame")

    out_main = out_dir / f"{dataset_name}.parquet"
    out_geometry = gpd.GeoSeries.from_xy(
        x=geodata.pop("longitude"), 
        y=geodata.pop("latitude"), 
        crs="EPSG:4326", 
    )

    geodata = gpd.GeoDataFrame(geodata, geometry=out_geometry)

    # Sempre grava os dados recém-lidos: uma reexecução (mesma pasta, ver get_run_date) substitui o arquivo.
    # A gravação é atômica, então uma falha no meio mantém o arquivo anterior intacto.
    if out_main.exists():
        log.info("O arquivo %s já existe e será substituído", out_main)

    with atomic_output(out_main) as tmp:
        geodata.to_parquet(tmp, index=True, write_covering_bbox=True)

    log.info("Exportado para o formato GeoParquet: %s", out_main)

    # df.info() escreve no buffer (por padrão, stdout) e retorna None: captura o texto para o log
    buffer = io.StringIO()
    geodata.info(buf=buffer)
    log.info("Resumo do GeoDataFrame:\n%s", buffer.getvalue())

    out_files = {
        "main": {
            "name": out_main.as_posix(),
            "hash": calc_hash(out_main)
        },
        # "related": {}
    }

    return out_files
