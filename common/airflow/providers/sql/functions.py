import logging


log = logging.getLogger("airflow.task")


def read_sql_from_file(filename) -> str:
    with open(filename, "r") as f:
        sql = f.read()

    return sql


def read_sql_in_chunks(reader, sql, conn, chunksize: int, dtype=None, **kwargs):
    """Lê uma consulta em blocos de `chunksize` linhas e devolve um único DataFrame.

    - reader: pd.read_sql ou gpd.read_postgis (qualquer leitor do pandas que aceite `chunksize`).
    - conn: Connection do SQLAlchemy. Usa stream_results (cursor no servidor, quando o driver suporta), para o banco
      não entregar o resultado inteiro de uma vez.
    - dtype: aplicado de novo após juntar os blocos, porque categorias de blocos diferentes não se combinam.

    Os blocos são concatenados ao final: o ganho é no pico de memória da busca, não no tamanho do DataFrame final.
    """
    import pandas as pd  # dentro da função: este módulo é importado pelas DAGs, e o pandas pesa no parse

    streaming_conn = conn.execution_options(stream_results=True)
    read_kwargs = dict(kwargs, chunksize=chunksize)

    if dtype is not None:
        read_kwargs["dtype"] = dtype

    chunks, rows = [], 0

    for number, chunk in enumerate(reader(sql, streaming_conn, **read_kwargs), start=1):
        rows += len(chunk)
        log.info("Bloco %s lido: %s linhas (total: %s)", number, len(chunk), rows)
        chunks.append(chunk)

    if not chunks:
        # Sem nenhum bloco: lê sem chunksize para devolver o DataFrame vazio com as colunas
        return reader(sql, conn, **({**kwargs, "dtype": dtype} if dtype is not None else kwargs))

    # Sem index_col, cada bloco vem com índice próprio (0..n): renumera para não repetir índices
    data = pd.concat(chunks, ignore_index=kwargs.get("index_col") is None)

    if dtype is not None:
        data = data.astype({col: kind for col, kind in dtype.items() if col in data.columns})

    log.info("Leitura em blocos concluída: %s linhas em %s blocos", rows, len(chunks))

    return data
