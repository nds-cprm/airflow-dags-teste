# Geoquímica

DAGs que copiam os resultados analíticos de geoquímica do banco de **consistência** (Postgres, tabelas ESRI) para os bancos **DGM** ou **DHT** (Postgres/PostGIS). Cada dataset é descrito por um YAML em [inputs/](inputs/), e a DAG é gerada a partir dele: para incluir um dataset, crie um YAML, sem copiar código.

## DAGs

| Arquivo da DAG | YAMLs | DAGs geradas | Sanitização das análises |
| --- | --- | --- | --- |
| [analise_quimica.dag.py](analise_quimica.dag.py) | `inputs/*/analise_quimica_*.yaml` (uma DAG por YAML) | `digeoq_analise_quimica_*` (7) e `digate_analise_quimica_*` (3) | Valores numéricos com qualificador (`<`, `>`), `I` (insuficiente) e `N` (não analisado) |
| [analise_mineralometrica.dag.py](analise_mineralometrica.dag.py) | `inputs/dgm/analise_mineralometrica.yaml` | `digeoq_analise_mineralometrica` | Valores semiquantitativos (`S1` a `S85`) e qualitativos (`X`, `Y`, `Z`), mais a tabela de pesagem |
| [contagem_pintas_au.dag.py](contagem_pintas_au.dag.py) | `inputs/dgm/contagem_pintas_au.yaml` | `digeoq_contagem_de_pintas_au` | Contagens inteiras por faixa granulométrica |

Nenhuma DAG tem agendamento (`schedule: null`): são disparadas manualmente.

## Fluxo

```
extract_bronze_table -> sanitize_survey_dataset ─┐
                     -> sanitize_assay_dataset ──┼-> write_postgres -> refresh_matviews
                     -> sanitize_weight_dataset ─┘   (só mineralometria)
```

1. **`extract_bronze_table`**: lê a tabela de origem inteira (`SELECT * FROM <schema>.<tabela>`, com `primaryKeyColumn` como índice), normaliza os nomes das colunas (`slugify`) e grava um Parquet na camada *bronze*. Aborta se a tabela estiver vazia ou se o identificador não for único. Também lê as colunas da tabela de amostras no destino para separar as colunas de amostra (*survey*) das colunas de análise (*assay*); as de `excludedColumns` e `weightColumns` ficam de fora das análises. Ver [Leitura em blocos](#leitura-em-blocos).
2. **`sanitize_survey_dataset`**: monta o `GeoDataFrame` das amostras a partir das colunas de coordenadas (`geometryColumn`), converte `duplicata` para booleano e as colunas de `timestampColumn` para data (colunas ausentes na tabela são ignoradas). Datas preenchidas que não seguem o `format` do YAML ficam vazias, e o log da task registra um aviso por coluna com a quantidade, exemplos dos valores e até 10 ObjectIDs. Amostras sem coordenada (geometria nula, vazia ou com x/y vazios) são descartadas, e o log da task registra quantas e os ObjectIDs; se nenhuma sobrar, a task falha. Grava na camada *silver*.
3. **`sanitize_assay_dataset`**: transforma as colunas de análise em linhas (uma por amostra e analito), trata ausentes e normaliza os valores segundo as regras de cada tipo (ver [common/sanitize.py](common/sanitize.py) e [common/tasks/](common/tasks/)). Aborta se algum valor não seguir o padrão esperado. Grava na camada *silver*.
4. **`sanitize_weight_dataset`** (só mineralometria): trata as colunas de pesagem (`weightColumns`) como numéricas.
5. **`write_postgres`**: numa transação, executa `TRUNCATE ... CASCADE` na tabela de amostras e grava amostras, análises e pesagem. Resultados de análise e pesagem de amostras descartadas (sem coordenada) também são descartados, com aviso no log.
6. **`refresh_matviews`**: atualiza as *materialized views* de `matViews`, na ordem do YAML (as dependentes por último), numa única transação: `REFRESH MATERIALIZED VIEW` seguido de `ANALYZE` em cada uma, sem workers paralelos (`SET LOCAL max_parallel_workers_per_gather = 0`). Um nome sem schema usa `public`. Por ser uma task separada, uma falha aqui é repetida sozinha, sem refazer o `TRUNCATE` e a carga. Sem `matViews`, a task fica como *skipped*.

A carga é **total** (truncate + insert), não incremental.

## Destino (DGM ou DHT)

Cada YAML declara o banco de destino em **`destination.to`**, que aceita apenas `"dgm"` ou `"dht"` (outro valor falha na importação). Cada banco tem sua Connection padrão:

| `destination.to` | Connection padrão |
| --- | --- |
| `dgm` | Variable `GEOSGB_DGM_CONNECTION` (padrão `geosgb_dgm_homolog`) |
| `dht` | Variable `GEOSGB_DHT_CONNECTION` (padrão `geosgb_dht_homolog`) |

As tasks compartilhadas `extract_bronze_table` (leitura das colunas de destino) e `write_postgres` (gravação) usam `etl.destination.get_connection_name()`: o `connectionName` definido pela DAG ou, se vazio, a Connection padrão de `destination.to`, lida na execução.

| DAGs | Destino |
| --- | --- |
| `digeoq_analise_quimica_*` e `digate_analise_quimica_*` ([analise_quimica.dag.py](analise_quimica.dag.py)) | Param `destination_connection`; padrão do banco em `destination.to` (`dgm` ou `dht`) |
| `digeoq_analise_mineralometrica` ([analise_mineralometrica.dag.py](analise_mineralometrica.dag.py)) | Param `destination_connection`; padrão do banco DGM (`to: "dgm"`) |
| `digeoq_contagem_de_pintas_au` ([contagem_pintas_au.dag.py](contagem_pintas_au.dag.py)) | Param `destination_connection`; padrão do banco DGM (`to: "dgm"`) |

- **Param `destination_connection` (todas as DAGs):** criado por `DestinationETL.param()`, herdado de `DestinationConfig` ([common/airflow/models.py](../../common/airflow/models.py)), junto com `read_chunksize`. `etl_conf.build_dag_params()` preenche `connectionName` com `"{{ params.destination_connection }}"`, que o Airflow renderiza na execução porque as classes declaram `template_fields`. O padrão do param é calculado no parse: `connectionName` do YAML, se informado; senão, a Variable do banco. Uma mudança na Variable ou no YAML só vale após o próximo parse. Disparos agendados (ou sem alterar o campo) usam esse padrão. **Precedência na execução: valor do disparo > `connectionName` do YAML > Variable do banco.**
- **YAML:** informe `destination.to`. Os YAMLs trazem `destination.connectionName` **comentado**, com o nome da Connection de produção (`geosgb_dgm_prod` ou `geosgb_dht_prod`), só como referência. Se for descomentado, passa a ser o padrão do param no lugar da Variable (o valor do disparo ainda pode trocá-lo). Quem decide o banco é `destination.to`; a pasta dentro de `inputs/` é livre e só organiza os arquivos.

## Leitura em blocos

O tamanho dos blocos de leitura da origem (`extract_bronze_table`) é decidido, nesta ordem:

1. **Param `read_chunksize`** do disparo manual (todas as DAGs da geoquímica).
2. **`etl.source.chunksize`** do YAML (vem comentado: `# chunksize: 50000`).
3. **Variable `GEOSGB_READ_CHUNKSIZE`**, global para todo o `sgb`.

O padrão do param, calculado no parse da DAG, é o `chunksize` do YAML ou, sem ele, a Variable. Disparos agendados (ou sem alterar o campo) usam esse padrão. A DAG preenche `etl.source.chunksize` com `"{{ params.read_chunksize }}"`, renderizado na execução (`SourceETL` declara `template_fields`).

| Valor resultante | Comportamento |
| --- | --- |
| vazio | Lê a tabela de uma vez, com `PostgresHook.get_pandas_df`. É o comportamento original. |
| inteiro > 0 (ex.: `50000`) | Lê em blocos desse número de linhas, com `read_sql_in_chunks` ([common/airflow/providers/sql/functions.py](../../common/airflow/providers/sql/functions.py)). |
| outro valor (texto, `0`, negativo) | No YAML, falha na importação; na Variable, falha na task. O param do disparo só aceita vazio ou inteiro ≥ 1. |

Como funciona a leitura em blocos:

- Usa uma conexão SQLAlchemy da mesma Connection de origem (`source.connectionName` do YAML ou, sem ele, `GEOQUIMICA_CONNECTION`) com `stream_results=True`. No Postgres (psycopg2), isso abre um **cursor no servidor**: o banco entrega um bloco por vez, em vez do resultado inteiro.
- Cada bloco é registrado no log (`Bloco N lido: ... linhas (total: ...)`).
- Ao final, os blocos são **concatenados** num único DataFrame, com o mesmo índice e os mesmos tipos da leitura direta. As validações (tabela vazia, identificador único) rodam sobre o resultado completo.

O ganho é no **pico de memória da busca** (sem o cursor no servidor, o driver guardaria o resultado inteiro e o DataFrame ao mesmo tempo), **não no tamanho final**: as tasks seguintes precisam da tabela inteira, porque a sanitização transforma as colunas em linhas e valida o conjunto todo. Use a Variable quando a task de extração estourar memória; o valor depende da largura da tabela e da memória do worker.

## Configuração

Todas as Variables são lidas por [common/airflow/settings.py](../../common/airflow/settings.py) e são opcionais. Lista completa no [README do sgb](../../README.md).

| Variable | Padrão | Uso na geoquímica |
| --- | --- | --- |
| `GEOQUIMICA_CONNECTION` | (sem padrão) | Connection de origem das DAGs cujo YAML não informa `source.connectionName` (hoje, todas: o campo fica comentado nos YAMLs, como referência). **Precedência: `connectionName` do YAML > `GEOQUIMICA_CONNECTION`**; sem nenhum dos dois, a task falha |
| `GEOSGB_DGM_CONNECTION` | `geosgb_dgm_homolog` | Destino das DAGs com `to: "dgm"` |
| `GEOSGB_DHT_CONNECTION` | `geosgb_dht_homolog` | Destino das DAGs com `to: "dht"` |
| `GEOSGB_READ_CHUNKSIZE` | vazia | Leitura em blocos da origem, quando nem o param nem o YAML a definem (ver acima) |
| `GEOSGB_TEMP_DIR` | `/tmp/geosgb` | Raiz dos arquivos intermediários |

### Arquivos intermediários

Ficam sob `GEOSGB_TEMP_DIR`, no layout de [common/utils/medallion.py](../../common/utils/medallion.py), com o nome da DAG:

- `bronze/<dag_id>/AAAA/MM/DD/<schema>_<tabela>.parquet` (extração)
- `silver/<dag_id>/<schema>_<tabela_destino>.parquet` (amostras, análises e pesagem)

`AAAA/MM/DD` é a data da execução da DAG (`data_interval_end`, no fuso do Airflow), não a do relógio: refazer a mesma execução grava na mesma pasta. Cada task falha com `FileNotFoundError` se o arquivo da task anterior não existir. Com mais de um worker (Celery), `GEOSGB_TEMP_DIR` precisa ser um volume compartilhado. Os arquivos antigos são apagados pela DAG `geosgb_limpeza_temp` (ver [Manutenção](../../README.md#manutenção)).

## Como adicionar um dataset

Crie um YAML em `inputs/` (a pasta é livre; `dgm/` e `dht/` só organizam). Para análise química, o nome precisa seguir `analise_quimica_*.yaml`. Estrutura:

```yaml
name: "digeoq_analise_quimica_solo"     # dag_id
schedule: null
description: "Dados de análise química de solo"
tags: ["geoquimica", "postgresql", "ESRI", "digeoq"]
dagArgs: {}                    # opcional; argumentos extras do @dag (sobrescreve start_date, catchup e max_active_runs padrão)
etl:
  source:
    # connectionName: "geoquimica-consistencia-prod"  # opcional; sem ele, vale a Variable GEOQUIMICA_CONNECTION
    schema: "degeo"
    table: "solo_resultados_analiticos"
    primaryKeyColumn: "objectid"
    # chunksize: 50000                 # opcional; ver "Leitura em blocos"
    geometryColumn: {xColumn: "longitude", yColumn: "latitude", srid: 4674}
    timestampColumn:
      - {name: "data_de_analise", format: "%d/%m/%Y"}
    # weightColumns: [...]               # só mineralometria
  destination:
    to: "dgm"                            # obrigatório: "dgm" ou "dht"
    # connectionName: "geosgb_dgm_prod"  # opcional; ver "Destino"
    schema: "geoquimica"
    surveyTable: {name: "solo_amostras", primaryKeyColumn: "fid", geometryColumn: "geometry"}
    assayTable:
      name: "solo_analises_quimicas"
      indexColumns: ["amostra", "analito", "unidade"]
      valueColumn: ["qualificador", "valor"]
      excludedColumns: ["globalid", "lote", "ra", "metodo", "finalidade", "created_user", "created_date", "last_edited_user", "last_edited_date"]
    # weightTable: {...}                 # só mineralometria
    matViews: ["arcgis.solo_amostras", "arcgis.solo_analises_quimicas", "arcgis.solo_pivot_join"]
```

O modelo está em [common/models.py](common/models.py) (`GeoquimicaETLConfig`). As tabelas de destino precisam existir; as colunas de amostra são lidas da tabela `surveyTable` no destino.

## Executar localmente

```bash
# a partir da raiz do repositório, com o virtualenv pyenv "airflow" (ver CLAUDE.md)
AIRFLOW_HOME=/home/mota/airflow ~/.pyenv/versions/airflow/bin/airflow dags test digeoq_analise_quimica_solo
```

Requer as Connections de origem e destino configuradas e acesso de rede aos bancos.
