# Siagas

DAG que extrai os pontos d'água do **Siagas** (Sistema de Informações de Águas Subterrâneas, SQL Server) e grava um **GeoParquet** na camada *bronze*. Ainda não há carga em banco de destino: a DAG termina no arquivo.

## DAG

| `dag_id` | Arquivo | Agendamento |
| --- | --- | --- |
| `siagas` | [siagas.dag.py](siagas.dag.py) | nenhum (`schedule=None`): disparo manual |

Uma única task, `extract_from_siagas`, declarada com TaskFlow (`@dag` e `task(...)`, como as demais DAGs do sgb) a partir de `extract_data_from_siagas` em [functions.py](functions.py). A função fica fora do arquivo da DAG para ser testável sem o Airflow.

## Fluxo

1. Executa a consulta de [sql/siagas.sql](sql/siagas.sql) (`SELECT * FROM SIAGAS.Consulta.VW_Siagas_Airflow`) na Connection do Siagas. A leitura pode ser feita de uma vez ou em blocos (ver [Leitura em blocos](#leitura-em-blocos)).
2. Converte os nomes das colunas para minúsculas, usa `idt_ponto` como índice e lê como `category` as colunas repetitivas (`geocodigo_municipio`, `nome_municipio`, `uf`, `sureg`, `natureza_ponto`, `tipo_situacao`, `uso_agua`, `aquifero`, `status_rimas`).
3. Monta a geometria a partir de `longitude` e `latitude`, que a view entrega em **EPSG:4326** (`SOURCE_CRS` em `functions.py`), e a reprojeta para o SRID de `GEOSGB_DEFAULT_SRID` (padrão `4674`, SIRGAS 2000).
4. Grava `bronze/siagas/AAAA/MM/DD/siagas.parquet` sob `GEOSGB_TEMP_DIR` (`AAAA/MM/DD` é a data da execução da DAG, `data_interval_end` no fuso do Airflow), com `write_covering_bbox=True`. Se o arquivo já existir (a mesma execução refeita), é substituído pelos dados recém-lidos. A gravação é atômica (`atomic_output`): o arquivo é gravado num temporário na mesma pasta e só troca o anterior ao terminar, então uma falha no meio mantém o arquivo anterior intacto.
5. Devolve no XCom o caminho do arquivo e o hash MD5 do arquivo recém-gravado (`{"main": {"name": ..., "hash": "md5:..."}}`).

## Params de disparo manual

A configuração da DAG é um `ETLConfig` mínimo, criado no próprio [siagas.dag.py](siagas.dag.py) (sem YAML), com `destination=DestinationConfig(to="dht")` e `source=SourceConfig()` vazios ([common/airflow/models.py](../../common/airflow/models.py)). `build_dag_params()` cria os mesmos params de todas as DAGs de ETL:

| Param | Padrão (calculado no parse) | Efeito hoje |
| --- | --- | --- |
| `read_chunksize` | Variable `GEOSGB_READ_CHUNKSIZE` | Leitura em blocos do SQL Server (ver abaixo) |
| `destination_connection` | Variable `GEOSGB_DHT_CONNECTION` (banco DHT) | **Nenhum**: o Siagas ainda não grava em banco. Passará a valer quando a carga for criada |

## Leitura em blocos

O param **`read_chunksize`** define as linhas por bloco na leitura do SQL Server.

| Valor | Comportamento |
| --- | --- |
| vazio | Lê a consulta de uma vez, com `MsSqlHook.get_pandas_df`. É o comportamento original. |
| inteiro ≥ 1 (ex.: `50000`) | Lê em blocos desse número de linhas, com `read_sql_in_chunks` ([common/airflow/providers/sql/functions.py](../../common/airflow/providers/sql/functions.py)), e junta os blocos ao final. As colunas `category` são reaplicadas após a junção. |

- **Padrão do param:** a Variable `GEOSGB_READ_CHUNKSIZE`, lida quando o Airflow processa a DAG. Como o Siagas não tem YAML, não há valor intermediário: a precedência é **valor do disparo > Variable**. Uma mudança na Variable só aparece no formulário (e só vale para execuções agendadas) após o próximo parse.
- **Como chega à task:** a task recebe `etl_conf` como argumento; o Airflow renderiza o template em `etl.source.chunksize`, e a função o lê com `etl.source.get_chunksize()`, que converte o valor com `parse_chunksize` ([common/airflow/settings.py](../../common/airflow/settings.py)). Um valor inválido (texto, `0`, negativo) faz a task falhar com mensagem clara.
- **Ganho:** o pico de memória durante a busca, não o tamanho final, porque os blocos são concatenados antes de montar o `GeoDataFrame`. O driver `pymssql` já busca as linhas aos poucos, então o ganho aqui tende a ser menor que no Postgres.

## Configuração

Todas as Variables são lidas por [common/airflow/settings.py](../../common/airflow/settings.py) e são opcionais. Lista completa no [README do sgb](../../README.md).

| Variable | Padrão | Uso no Siagas |
| --- | --- | --- |
| `SIAGAS_CONNECTION` | `siagas_default` | Connection SQL Server de origem |
| `GEOSGB_READ_CHUNKSIZE` | vazia | Padrão do param `read_chunksize` |
| `GEOSGB_DEFAULT_SRID` | `4674` | SRID da geometria no arquivo de saída |
| `GEOSGB_TEMP_DIR` | `/tmp/geosgb` | Raiz do arquivo de saída (camada *bronze*) |

A Connection é criada na UI ou no CLI do Airflow; a Variable guarda só o nome dela.

## Executar localmente

```bash
# a partir da raiz do repositório, com o virtualenv pyenv "airflow" (ver CLAUDE.md)
AIRFLOW_HOME=/home/mota/airflow ~/.pyenv/versions/airflow/bin/airflow dags test siagas
```

Requer a Connection do Siagas configurada e acesso de rede ao SQL Server.
