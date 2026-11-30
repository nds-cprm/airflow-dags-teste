# Geobank

DAGs que copiam as feature classes do **Geobank** (Oracle, armazenadas com ESRI ArcSDE / `ST_Geometry`) para o banco **Postgres/PostGIS** do SGB. Cada YAML em [inputs/](inputs/) (um por dataset, no mesmo formato da geoquímica) gera uma DAG, todas com a mesma estrutura, definida em [geobank.dag.py](geobank.dag.py).

## Datasets

| DAG (`dag_id`) | Origem (Oracle) | Destino (Postgres) |
| --- | --- | --- |
| `aflora` | `aflora.af_layer` | `geobank.aflora_af_layer` |
| `petro` | `petrografia.pet_layer` | `geobank.petrografia_pet_layer` |
| `recmin` | `recmin.rm_layer` | `geobank.recmin_rm_layer` |
| `paleo` | `paleo.pl_layer` | `geobank.paleo_pl_layer` |
| `geocron` | `geocronologia.gr_layer` | `geobank.geocronologia_gr_layer` |
| `lito` | `litoestratigrafia.ue_layer` | `geobank.litoestratigrafia_ue_layer` |

As DAGs não têm agendamento (`schedule: null`): são disparadas manualmente.

## Fluxo

```
extract_sde_feature_classes -> analyze_dataset -> clean_dataset -> write_postgres
```

1. **`extract_sde_feature_classes`**: reflete a tabela SDE no Oracle (`SDETable`, `STGeometry`), lê os dados para um `GeoDataFrame`, renomeia a chave e a geometria, converte para `Multi*` quando a camada é multi-parte e grava um **GeoParquet** na camada *bronze* (`geobank_<schema>_<tabela>.parquet`).
2. **`analyze_dataset`**: só diagnostica. Aborta se houver FIDs duplicados e registra no log: tipos de geometria, SRID de origem e de destino, geometrias vazias, geometrias inválidas e *null bytes* (`\x00`) em colunas de texto.
3. **`clean_dataset`**: aplica as correções conforme a análise: remove *null bytes*, reprojeta para o SRID padrão e, para geometrias inválidas, tenta reparar com `make_valid(method="linework")`. Grava um **GeoPackage** na camada *silver* com as layers `valid` (dados finais) e, quando houver problemas, `invalid` e `invalid_after_autorepair` (motivos da invalidez, para auditoria).
4. **`write_postgres`**: lê a layer `valid` e, na Connection de destino (ver [Params de disparo manual](#params-de-disparo-manual)), **numa única transação**, executa `TRUNCATE`, a carga (`to_postgis`, em blocos de 5.000 linhas, com o índice gravado como `fid`) e `ANALYZE`. Se algo falhar, o rollback preserva os dados anteriores. Ao terminar com sucesso, emite um evento do `Dataset` `geobank` (alias), com o número de linhas e a data da carga.

A carga é **total** (truncate + insert), não incremental. A tabela de destino precisa existir e aceitar as colunas e geometrias nulas ou vazias, se houver.

## Configuração

### Variables

Todas as Variables são lidas por `sgb/common/airflow/settings.py`, em tempo de execução, e são opcionais (sem a Variable vale o padrão). Convenção de nomes: `GEOSGB_*` para o que é comum a todo o `sgb`, `GEOBANK_*` para o que é só do Geobank. As terminadas em `_CONNECTION` guardam o **nome** de uma Connection do Airflow, que é criada na UI ou no CLI.

| Variable | Padrão | Efeito |
| --- | --- | --- |
| `GEOBANK_CONNECTION` | `geobank_prod` | Connection Oracle de origem dos datasets sem `source.connectionName` no YAML |
| `GEOSGB_DGM_CONNECTION` | `geosgb_dgm_homolog` | Connection padrão de destino com `to: dgm` (todos os datasets atuais) |
| `GEOSGB_DHT_CONNECTION` | `geosgb_dht_homolog` | Connection padrão de destino com `to: dht` |
| `GEOSGB_TEMP_DIR` | `/tmp/geosgb` | Raiz dos arquivos intermediários (ver abaixo) |
| `GEOSGB_FEATURE_ID_FIELD_NAME` | `fid` | Nome da coluna de identificador no destino |
| `GEOSGB_GEOMETRY_FIELD_NAME` | `geometry` | Nome da coluna de geometria no destino |
| `GEOSGB_DEFAULT_SRID` | `4674` | SRID de destino (SIRGAS 2000); camadas em outro SRID são reprojetadas |
| `GEOSGB_ORACLE_THICK_MODE` | `true` | `true` usa o Oracle Instant Client (modo *thick*); `false` usa o modo *thin* |
| `GEOSGB_READ_CHUNKSIZE` | vazia | Vazia: lê a camada de uma vez. Inteiro > 0: lê do Oracle em blocos desse número de linhas e junta ao final. Último recurso: o param `read_chunksize` e o `source.chunksize` do YAML têm precedência |

### Arquivos intermediários

Ficam sob `GEOSGB_TEMP_DIR`, no layout do `common/utils/medallion.py`:

- `bronze/geobank_<schema>_<tabela>/AAAA/MM/DD/geobank_<schema>_<tabela>.parquet`
- `silver/geobank_<schema>_<tabela>/geobank_<schema>_<tabela>.gpkg`

`AAAA/MM/DD` é a data da execução da DAG (`data_interval_end`, no fuso do Airflow), não a do relógio: refazer a mesma execução grava na mesma pasta. Cada task falha com `FileNotFoundError` se o arquivo da task anterior não existir. Com mais de um worker (Celery), `GEOSGB_TEMP_DIR` precisa apontar para um volume **compartilhado**; do contrário cada worker enxerga um `/tmp` diferente. Os arquivos antigos são apagados pela DAG `geosgb_limpeza_temp` (ver [Manutenção](../../README.md#manutenção)).

## Como adicionar ou alterar um dataset

Cada dataset tem o próprio YAML em `inputs/<pasta>/<name>.yaml`, no mesmo formato dos YAMLs da geoquímica: campos da DAG na raiz e `source`/`destination` dentro de `etl`. A DAG lê todos os arquivos de `inputs/*/*.yaml`; para incluir um dataset, crie um arquivo novo, sem alterar a DAG. A pasta é livre (os atuais ficam em `inputs/dgm/`); o banco de destino vem de `destination.to`. Exemplo ([inputs/dgm/aflora.yaml](inputs/dgm/aflora.yaml)):

```yaml
name: "aflora"                 # dag_id (obrigatório)
schedule: null                 # opcional; expressão cron ou preset do Airflow
description: "Afloramentos (AFLORA) do Geobank"  # opcional
tags:
  - "geobank"
  - "ESRI"
dagArgs: {}                    # opcional; argumentos extras do @dag (sobrescreve start_date, catchup e max_active_runs padrão)
etl:
  source:                      # feature class no Oracle/ArcSDE (obrigatório)
    schema: "aflora"
    table: "af_layer"
    # connectionName: "geobank_prod"  # opcional; sem ele, vale a Variable GEOBANK_CONNECTION
    # chunksize: 50000         # linhas por bloco na leitura da origem (vazio: lê de uma vez)
  destination:                 # tabela no Postgres (obrigatório)
    to: "dgm"                  # "dgm" ou "dht"
    # connectionName: "geosgb_dgm_prod"
    schema: "geobank"
    table: "aflora_af_layer"
```

Cada arquivo vira um `GeobankETLConfig` ([models.py](models.py)), que estende as classes base de [common/airflow/models.py](../../common/airflow/models.py). O carregador (`GeobankETLConfig.from_yaml`) falha na importação, com mensagem clara que cita o arquivo, se faltar `name`, `etl`, `source`, `destination`, o `schema`/`table` de cada um ou se `destination.to` não for `dgm` ou `dht`. As tasks recebem esse objeto.

| Arquivo | DAG | Origem | Destino |
| --- | --- | --- | --- |
| [inputs/dgm/aflora.yaml](inputs/dgm/aflora.yaml) | `aflora` | `aflora.af_layer` | `geobank.aflora_af_layer` (dgm) |
| [inputs/dgm/geocron.yaml](inputs/dgm/geocron.yaml) | `geocron` | `geocronologia.gr_layer` | `geobank.geocronologia_gr_layer` (dgm) |
| [inputs/dgm/lito.yaml](inputs/dgm/lito.yaml) | `lito` | `litoestratigrafia.ue_layer` | `geobank.litoestratigrafia_ue_layer` (dgm) |
| [inputs/dgm/paleo.yaml](inputs/dgm/paleo.yaml) | `paleo` | `paleo.pl_layer` | `geobank.paleo_pl_layer` (dgm) |
| [inputs/dgm/petro.yaml](inputs/dgm/petro.yaml) | `petro` | `petrografia.pet_layer` | `geobank.petrografia_pet_layer` (dgm) |
| [inputs/dgm/recmin.yaml](inputs/dgm/recmin.yaml) | `recmin` | `recmin.rm_layer` | `geobank.recmin_rm_layer` (dgm) |

## Params de disparo manual

Cada DAG do Geobank tem dois params. O padrão de ambos é calculado no parse da DAG; disparos agendados (ou sem alterar o campo) usam esse padrão, e uma mudança na Variable ou no YAML só vale após o próximo parse. Os dois chegam às tasks como template (`{{ params.<nome> }}`), renderizado na execução. Criados por `etl_conf.build_dag_params()`, com os métodos herdados de [common/airflow/models.py](../../common/airflow/models.py), os mesmos de todas as DAGs de ETL. Na task, `etl.source.get_chunksize()` e `etl.destination.get_connection_name()` leem os valores já renderizados.

| Param | Uso | Padrão | Precedência na execução |
| --- | --- | --- | --- |
| `destination_connection` | Connection Postgres onde `write_postgres` grava | `destination.connectionName` do YAML ou, sem ele, a Connection padrão de `destination.to` (`GEOSGB_DGM_CONNECTION` ou `GEOSGB_DHT_CONNECTION`) | disparo > `connectionName` > Variable do banco |
| `read_chunksize` | Linhas por bloco na leitura do Oracle (vazio = lê a camada de uma vez) | `source.chunksize` do YAML ou, sem ele, `GEOSGB_READ_CHUNKSIZE` | disparo > `chunksize` > Variable |

- **`destination.to`** é obrigatório no YAML (`dgm` ou `dht`); todos os datasets atuais usam `dgm`. Um valor diferente falha na importação.
- **`destination.connectionName`** é opcional; fica comentado em cada YAML com a Connection de produção (`geosgb_dgm_prod`), como na geoquímica.
- **`source.connectionName`** é opcional: a Connection Oracle de origem daquele dataset. Sem ele, vale a Variable `GEOBANK_CONNECTION` (lida na execução). Não é param de disparo. **Precedência: `connectionName` do YAML > `GEOBANK_CONNECTION` > `geobank_prod`.** Fica comentado em cada YAML.
- Um `chunksize` inválido no YAML (texto, `0`, negativo) falha na importação.

## Dependências e particularidades

- **Providers**: `apache-airflow-providers-oracle` e `apache-airflow-providers-postgres` (instalados pela imagem).
- **Oracle Instant Client** e GDAL, presentes na imagem `airflow-spatial`.
- **SQLAlchemy 1.4** (exigido pelo Airflow 2.11) não tem o dialeto `oracle+oracledb`. A compatibilidade fica em `common/airflow/providers/oracle/engine.py` (`get_oracle_engine`), que também inicializa o cliente Oracle uma vez por processo. Remover quando migrar para o SQLAlchemy 2 / Airflow 3.
- Parâmetros de `clean_dataset`: `auto_repair_geometry` (padrão `True`) e `auto_repair_method` (padrão `linework`).

## Executar localmente

```bash
# a partir da raiz do repositório, com o virtualenv pyenv "airflow" (ver CLAUDE.md)
AIRFLOW_HOME=/home/mota/airflow ~/.pyenv/versions/airflow/bin/airflow dags test aflora
```

Requer as Connections acima configuradas e acesso de rede ao Oracle e ao Postgres.
