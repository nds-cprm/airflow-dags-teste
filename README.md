# sgb

DAGs de ETL do SGB/CPRM, organizadas por domínio em [etl/](etl/), com o código compartilhado em [common/](common/). Este documento resume o código, aponta para o README de cada módulo de ETL e reúne o que é comum a todos: **Airflow Variables**, **params de disparo** e **Connections**.

## Resumo do código

```
sgb/
├── common/                         código compartilhado
│   ├── airflow/                    tudo o que depende do Airflow
│   │   ├── settings.py             getters das Variables (único ponto de leitura)
│   │   ├── defaults.py             default_args (tasks) e dag_defaults (start_date, catchup, max_active_runs)
│   │   ├── models.py               classes base das configurações de ETL (SourceConfig, DestinationConfig, ETLConfig)
│   │   └── providers/              hooks e funções por banco
│   │       ├── oracle/             get_oracle_engine (compatibilidade oracledb × SQLAlchemy 1.4)
│   │       ├── sql/                read_sql_in_chunks (leitura em blocos) e leitura de .sql
│   │       ├── postgres/, mssql/   hooks e consultas auxiliares
│   │       └── opensearch/         funções e operador de índice (sem DAG ativa)
│   ├── utils/
│   │   └── medallion.py            diretórios bronze/ e silver/ sob GEOSGB_TEMP_DIR e a limpeza deles
│   └── sqlalchemy/
│       ├── identifiers.py          nomes de schema/tabela citados no SQL montado como texto
│       └── sde/                    tipos e reflexão de tabelas ESRI ArcSDE (ST_Geometry)
├── etl/                            um subpacote por domínio
│   ├── geoquimica/                 DAGs geradas a partir de YAML
│   ├── geobank/                    Oracle/ArcSDE -> Postgres (um YAML por dataset)
│   └── siagas/                     SQL Server -> GeoParquet
├── maintenance/                    DAGs de manutenção (limpeza de GEOSGB_TEMP_DIR)
├── notebooks/                      exploração local (fora das DAGs)
└── tests/                          teste de integridade das DAGs (ignorado pelo Airflow via .airflowignore)
```

Convenções que atravessam os módulos:

- **Arquivos de DAG** terminam em `.dag.py`. Imports são absolutos a partir de `dags/` (`from sgb.etl.geoquimica...`, `from sgb.common.airflow...`), por isso os nomes das pastas não podem mudar.
- **Configuração por YAML** quando o domínio tem vários datasets (geoquímica, Geobank): para um dataset novo, acrescente um YAML, sem copiar a DAG.
- **Camadas intermediárias** (*bronze* = extração, *silver* = dados tratados) em arquivos Parquet/GeoPackage sob `GEOSGB_TEMP_DIR`, via `common/utils/medallion.py`. Cada task falha com `FileNotFoundError` se o arquivo da anterior não existir.
- **Partição do bronze** (`bronze/<dataset>/AAAA/MM/DD`) pela data da execução da DAG, e não pelo relógio: `get_bronze_out_dir(dataset, get_run_date(kwargs))`. A data é o `data_interval_end` no fuso do Airflow (o momento do disparo manual ou o momento agendado), então refazer a mesma execução (clear) grava na mesma pasta.
- **Gravação atômica:** para substituir um arquivo intermediário com segurança, grave com `with atomic_output(caminho) as tmp:` ([common/utils/medallion.py](common/utils/medallion.py)). O arquivo final só é trocado quando a gravação termina; uma falha no meio mantém o anterior. Usada no Siagas.
- **Padrões de DAG** em [common/airflow/defaults.py](common/airflow/defaults.py): `start_date` fixo (`2026-01-01 UTC`), `catchup=False` e `max_active_runs=1` (`dag_defaults`), além do `default_args` das tasks (owner, 1 retry após 10 min, `execution_timeout` de 3 h por tentativa). O `dagArgs` dos YAMLs pode sobrescrever o `dag_defaults`.
- **Falhas de dado ou de configuração** (tabela vazia, índice duplicado, valor fora do padrão) disparam `AirflowFailException`, que falha a task sem retry; não use `assert` (o Python o remove com `-O`). O retry fica para falhas transitórias.
- **Imports pesados** (pandas, geopandas, shapely, pyarrow, drivers como oracledb e pymssql) ficam dentro das tasks e funções, nunca no topo de um módulo que as DAGs importam: o scheduler reimporta cada arquivo de DAG periodicamente. O teste `test_dag_parse_does_not_import_heavy_modules` garante isso.
- **Log:** cada módulo define `log = logging.getLogger("airflow.task")` e usa só ele (nunca `logging.info(...)`, que vai para o logger raiz). Mensagens no formato do logging, `log.info("Gravando %s.%s", schema, tabela)`, sem f-string nem `%`. Em `except`, use `log.exception(...)` e `raise` (preserva o traceback).
- **SQL com nomes** (`TRUNCATE`, `REFRESH`, `ANALYZE`, `SELECT * FROM`): monte o nome com `qualified_name(conn, schema, tabela)` de [common/sqlalchemy/identifiers.py](common/sqlalchemy/identifiers.py), nunca interpolando o nome cru. Valores vão como parâmetro da consulta (`:valor` ou `%s`).
- **Variables** só por [common/airflow/settings.py](common/airflow/settings.py), lidas na execução.
- **Modelos de configuração:** cada módulo descreve suas DAGs com classes que estendem as de [common/airflow/models.py](common/airflow/models.py) (`SourceConfig`, `DestinationConfig`, `ETLConfig`). As tasks recebem o objeto de configuração.
- **Documentação na interface:** cada DAG tem `description` (do YAML) e `doc_md`, gerado por `etl_conf.doc_md()` a partir da configuração (origem, destino, params e o README do módulo). As subclasses de `SourceConfig`/`DestinationConfig` descrevem os próprios campos em `doc_lines()`. Sem `doc_md`, o `@dag` mostraria o docstring da função.
- **Params de disparo** saem de `ETLConfig.build_dag_params()`: o padrão é um valor do YAML ou de uma Variable, calculado no parse, e os campos do objeto viram templates Jinja (`{{ params.<nome> }}`) renderizados na execução.
- **Carga total** (truncate + insert) numa transação, quando há banco de destino.

## Módulos de ETL

| Módulo | DAGs | Origem → destino | Documentação |
| --- | --- | --- | --- |
| [etl/geoquimica](etl/geoquimica/) | 12: `digeoq_*` (análise química, mineralometria, pintas de Au) e `digate_*` (análise química) | Postgres de consistência → Postgres DGM ou DHT | [README](etl/geoquimica/README.md) |
| [etl/geobank](etl/geobank/) | 6: `aflora`, `petro`, `recmin`, `paleo`, `geocron`, `lito` | Oracle/ArcSDE → Postgres DGM | [README](etl/geobank/README.md) |
| [etl/siagas](etl/siagas/) | 1: `siagas` | SQL Server → GeoParquet (*bronze*), sem banco de destino | [README](etl/siagas/README.md) |

Os detalhes de cada módulo (fluxo das tasks, regras de sanitização, formato do YAML, destino, arquivos gerados e como executar) estão no README dele.

## Params de disparo manual

Todas as DAGs de ETL têm os mesmos params, definidos nas classes base de [common/airflow/models.py](common/airflow/models.py):

- `DestinationConfig.param()` cria `destination_connection` (padrão: `connectionName` ou a Connection padrão de `to`), e `get_connection_name()` o lê na task.
- `SourceConfig.param()` cria `read_chunksize` (padrão: `chunksize` ou `GEOSGB_READ_CHUNKSIZE`), e `get_chunksize()` o lê na task.
- `ETLConfig.build_dag_params()` junta os dois e troca `connectionName` e `chunksize` pelos templates `{{ params.destination_connection }}` e `{{ params.read_chunksize }}`. O Airflow os renderiza na execução porque as classes declaram `template_fields`.

```python
etl_conf = GeoquimicaETLConfig.from_yaml(...)   # ou GeobankETLConfig, ou ETLConfig no código (Siagas)
dag_params = etl_conf.build_dag_params()         # uma vez, antes de criar a DAG
@dag(..., params=dag_params)                     # as tasks recebem etl_conf
```

| Param | DAGs | Padrão (calculado no parse) | Detalhes |
| --- | --- | --- | --- |
| `read_chunksize` | Todas | `chunksize` do YAML ou, sem ele, `GEOSGB_READ_CHUNKSIZE` | Ver a leitura em blocos na [geoquímica](etl/geoquimica/README.md#leitura-em-blocos), no [Geobank](etl/geobank/README.md#params-de-disparo-manual) e no [Siagas](etl/siagas/README.md#leitura-em-blocos) |
| `destination_connection` | Todas | `destination.connectionName` do YAML ou, sem ele, a Variable do banco em `destination.to` (no Siagas, DHT) | Ver o destino na [geoquímica](etl/geoquimica/README.md#destino-dgm-ou-dht) e no [Geobank](etl/geobank/README.md#params-de-disparo-manual). O Siagas ainda não grava em banco: o param existe, mas não tem efeito até a carga ser criada |

Precedência na execução: **valor do disparo > valor do YAML > Variable**. Disparos agendados (ou sem alterar o campo) usam o padrão. Como o padrão é calculado no parse, uma mudança na Variable ou no YAML só vale após o próximo parse da DAG.

## Variables

### Como são lidas

- Todas passam por [common/airflow/settings.py](common/airflow/settings.py), que tem um getter por Variable. Não use `Variable.get` solto no código: acrescente um getter lá.
- A leitura é feita em **tempo de execução**, dentro das tasks, nunca na importação. A única exceção é o padrão dos params de disparo, calculado no parse.
- Todas são **opcionais**: sem a Variable vale o padrão da tabela.
- Nomes seguem `<PREFIXO>_<ASSUNTO>[_CONNECTION]`: `GEOSGB_*` para o que é comum, `GEOBANK_*`, `GEOQUIMICA_*` e `SIAGAS_*` para cada módulo. As terminadas em `_CONNECTION` guardam o **nome** de uma Connection do Airflow, não as credenciais.

### Globais: parâmetros

| Variable | Padrão | Getter | Efeito | Usada em |
| --- | --- | --- | --- | --- |
| `GEOSGB_TEMP_DIR` | `/tmp/geosgb` | `get_temp_dir()` | Raiz dos arquivos intermediários (`bronze/` e `silver/`). Com mais de um worker, deve ser um volume compartilhado. | Todos os módulos (via `medallion.py`) |
| `GEOSGB_TEMP_RETENTION_DAYS` | `7` | `get_temp_retention_days()` | Dias que os arquivos de `GEOSGB_TEMP_DIR` são mantidos. A DAG `geosgb_limpeza_temp` apaga, todo dia, as pastas do bronze de dias anteriores e os arquivos do silver não modificados nesse período. Inteiro >= 1; outro valor falha na task. | [Manutenção](#manutenção) |
| `GEOSGB_DEFAULT_SRID` | `4674` | `get_default_srid()` | SRID de destino (SIRGAS 2000); geometrias em outro SRID são reprojetadas. | Geobank, Siagas |
| `GEOSGB_FEATURE_ID_FIELD_NAME` | `fid` | `get_feature_id_field_name()` | Nome da coluna de identificador no destino. | Geobank |
| `GEOSGB_GEOMETRY_FIELD_NAME` | `geometry` | `get_geometry_field_name()` | Nome da coluna de geometria no destino. | Geobank |
| `GEOSGB_ORACLE_THICK_MODE` | `true` | `get_oracle_thick_mode()` | `true` usa o Oracle Instant Client (modo *thick*); `false`, o modo *thin*. Aceita `true`, `1`, `yes` e `sim`. | `providers/oracle/engine.py` (Geobank) |
| `GEOSGB_READ_CHUNKSIZE` | vazia | `get_read_chunksize()` | Último recurso para o tamanho dos blocos de leitura da origem (o param `read_chunksize` e o `chunksize` do YAML têm precedência). Vazia: lê de uma vez. Inteiro > 0: lê em blocos com cursor no servidor e junta ao final. Outro valor falha na task. | Todos os módulos |

### Globais: connections

| Variable | Padrão | Getter | Efeito | Usada em |
| --- | --- | --- | --- | --- |
| `GEOSGB_DGM_CONNECTION` | `geosgb_dgm_homolog` | `get_dgm_connection()` | Connection Postgres de destino **DGM**. | Geobank e geoquímica com `to: "dgm"` |
| `GEOSGB_DHT_CONNECTION` | `geosgb_dht_homolog` | `get_dht_connection()` | Connection Postgres de destino **DHT**. | Geobank e geoquímica com `to: "dht"` (hoje só geoquímica) |
| `GEOSGB_OPENSEARCH_CONNECTION` | `opensearch_default` | `get_opensearch_connection()` | Connection do OpenSearch. | `providers/opensearch` (sem DAG ativa) |

### Específicas de cada módulo

| Variable | Padrão | Getter | Efeito | Módulo |
| --- | --- | --- | --- | --- |
| `GEOQUIMICA_CONNECTION` | (sem padrão) | `get_geoquimica_connection()` | Connection de **origem** das DAGs da geoquímica sem `source.connectionName` no YAML (o YAML tem precedência). | [geoquímica](etl/geoquimica/README.md#configuração) |
| `GEOBANK_CONNECTION` | `geobank_prod` | `get_geobank_connection()` | Connection Oracle de origem dos datasets sem `source.connectionName` no YAML (o YAML tem precedência). | [Geobank](etl/geobank/README.md#variables) |
| `SIAGAS_CONNECTION` | `siagas_default` | `get_siagas_connection()` | Connection SQL Server de origem. | [Siagas](etl/siagas/README.md#configuração) |

## Connections necessárias

Criadas na UI ou no CLI do Airflow; nenhuma está definida neste repositório.

| Connection (padrão) | Tipo | Quem usa | Como mudar o nome |
| --- | --- | --- | --- |
| `geoquimica-consistencia-prod` | Postgres | Geoquímica (origem) | `GEOQUIMICA_CONNECTION` (o `source.connectionName` fica comentado nos YAMLs; se descomentado, tem precedência) |
| `geobank_prod` | Oracle | Geobank (origem) | `source.connectionName` do YAML ou `GEOBANK_CONNECTION` |
| `siagas_default` | SQL Server | Siagas (origem) | `SIAGAS_CONNECTION` |
| `geosgb_dgm_homolog` | Postgres | Geobank e geoquímica com `to: "dgm"` (destino) | `GEOSGB_DGM_CONNECTION`, ou `destination_connection` / `connectionName` |
| `geosgb_dht_homolog` | Postgres | Geoquímica com `to: "dht"` (destino) | `GEOSGB_DHT_CONNECTION`, ou `destination_connection` / `connectionName` |
| `opensearch_default` | OpenSearch | `providers/opensearch` (sem DAG ativa) | `GEOSGB_OPENSEARCH_CONNECTION` |

## Variables antigas (renomeadas, sem fallback)

Se existirem na UI, são **ignoradas**: renomeie-as.

| Antes | Agora |
| --- | --- |
| `GEOSGB_GEOBANK_CONNECTION` | `GEOBANK_CONNECTION` |
| `GEOQUIMICA_SRC_DATABASE`, `GEOQUIMICA_SRC_CONNECTION` | `GEOQUIMICA_CONNECTION` |
| `GEOQUIMICA_DST_DATABASE` | removida: o destino vem de `GEOSGB_DGM_CONNECTION` / `GEOSGB_DHT_CONNECTION` |
| `GEOSGB_SIAGAS_CONNECTION` | `SIAGAS_CONNECTION` |
| `GEOSGB_GOLD_CONNECTION` | `GEOSGB_DGM_CONNECTION` (novo padrão: `geosgb_dgm_homolog`) |

## Manutenção

A DAG `geosgb_limpeza_temp` ([maintenance/limpeza_temp.dag.py](maintenance/limpeza_temp.dag.py)) roda todo dia (`@daily`) e apaga os arquivos intermediários antigos de `GEOSGB_TEMP_DIR`, com a função `cleanup_temp_dir` de [common/utils/medallion.py](common/utils/medallion.py):

- **bronze** (`bronze/<dataset>/AAAA/MM/DD`): apaga as pastas de dias anteriores a hoje menos `GEOSGB_TEMP_RETENTION_DAYS` (padrão 7), pela data do caminho (a data da execução que gravou). "Hoje" é calculado no fuso do Airflow, o mesmo das pastas. Pastas fora desse layout não são tocadas e aparecem num aviso no log.
- **silver** (`silver/<dataset>/`): o silver é sobrescrito a cada execução, então só acumula arquivos de datasets que deixaram de rodar; apaga os arquivos não modificados no período.
- Remove as pastas que ficaram vazias. No silver, só as que também não foram modificadas no período, para não apagar a pasta que uma task em execução acabou de criar.
- Só atua dentro de `bronze/` e `silver/`, não segue links simbólicos e falha se `GEOSGB_TEMP_DIR` não existir.

No disparo manual, os params `retention_days` (vazio = Variable) e `dry_run` (só lista no log o que seria apagado) permitem simular ou usar outra retenção. Com mais de um worker, a limpeza só alcança todos os arquivos se `GEOSGB_TEMP_DIR` for um volume compartilhado, o que já é exigido pelas DAGs de ETL.

## Testes

O [tests/test_dag_integrity.py](tests/test_dag_integrity.py) importa todas as DAGs e confere as convenções. Rode a partir de `dags/sgb`, com o virtualenv do Airflow (o pytest está em [tests/requirements.txt](tests/requirements.txt)):

```bash
pip install -r tests/requirements.txt
python -m pytest tests
```

| Teste | O que garante |
| --- | --- |
| `test_no_import_errors` | Nenhum arquivo de DAG com erro de importação |
| `test_every_yaml_generates_a_dag`, `test_yaml_names_are_unique`, `test_no_unexpected_dags` | Cada YAML da geoquímica e do Geobank gera uma DAG, sem `name` repetido; DAGs fora de YAML precisam estar em `CODE_DAG_IDS` |
| `test_dag_has_tags`, `test_dag_owner` | Tags e owner `digeop` (do `default_args`) |
| `test_dag_has_documentation` | `description` e `doc_md` preenchidos, sem texto de modelo (`_summary_`) |
| `test_dag_defaults` | `start_date` fixo, `catchup=False` e `max_active_runs=1` (`dag_defaults`) |
| `test_tasks_have_retries_and_timeout` | Toda task com retry e `execution_timeout` |
| `test_dag_has_trigger_params` | Params `destination_connection` e `read_chunksize` |
| `test_dag_is_serializable` | A DAG serializa (o scheduler e o webserver usam a versão serializada) |
| [tests/test_dataset_uri.py](tests/test_dataset_uri.py) | URI do Dataset do Geobank: porta 5432 quando a Connection não tem porta, no formato AIP-60 |
| [tests/test_source_connection.py](tests/test_source_connection.py) | Connection de origem: `source.connectionName` do YAML > Variable (`GEOBANK_CONNECTION`, com padrão `geobank_prod`; `GEOQUIMICA_CONNECTION`, sem padrão: a task falha) |
| [tests/test_identifiers.py](tests/test_identifiers.py) | Citação de nomes no Postgres e no Oracle; os nomes dos YAMLs atuais não mudam no SQL |
| [tests/test_medallion_paths.py](tests/test_medallion_paths.py) | Partição do bronze pela data da execução (`get_run_date`): `data_interval_end`, fuso do Airflow |
| [tests/test_siagas_idempotency.py](tests/test_siagas_idempotency.py) | Siagas: a reexecução substitui o arquivo do bronze, e uma falha na gravação mantém o anterior |
| [tests/test_temp_cleanup.py](tests/test_temp_cleanup.py) | Limpeza de `GEOSGB_TEMP_DIR`: janela de retenção, silver, `dry_run`, layout desconhecido, links simbólicos e a Variable de retenção |
| `test_dag_parse_does_not_import_heavy_modules` | O parse das DAGs não carrega pandas, geopandas, shapely, pyarrow etc. (lista em `HEAVY_MODULES`) |

Os testes por DAG são parametrizados pelos `dag_id` esperados (YAMLs mais `CODE_DAG_IDS`), por isso uma DAG que deixa de carregar aparece como falha, e não some do relatório. Não dependem do ambiente local: usam um SQLite temporário (nunca o `airflow.db` do `AIRFLOW_HOME`) e leem as Variables pelo padrão do código. Uma DAG nova definida no código (sem YAML) precisa ser acrescentada a `CODE_DAG_IDS` (ETL) ou `MAINTENANCE_DAG_IDS` (manutenção, sem os params de ETL).

## Como estender

**Nova Variable**

1. Escolha o prefixo: `GEOSGB_` se for comum, ou o do módulo (`GEOBANK_`, `GEOQUIMICA_`, `SIAGAS_`).
2. Crie o getter em [common/airflow/settings.py](common/airflow/settings.py), com docstring e padrão.
3. Use o getter dentro da task e registre a Variable neste README (e no do módulo, se for específica).

**Novo módulo de ETL**

1. Crie `etl/<domínio>/` com os arquivos `*.dag.py` (sem `__init__.py`, como os demais).
2. Descreva a configuração com classes que estendem `SourceConfig`, `DestinationConfig` e `ETLConfig` ([common/airflow/models.py](common/airflow/models.py)), redeclarando como `field()` os campos que forem obrigatórios. Defina `readme` (ClassVar) e `doc_lines()` nas subclasses e passe `doc_md=etl_conf.doc_md()` ao `@dag`. Use `build_dag_params()` para os params, `default_args` e `dag_defaults` de `common/airflow/defaults.py` (`@dag(..., default_args=default_args, **dag_defaults)`) e os diretórios de `common/utils/medallion.py`.
3. Escreva o `README.md` do módulo e acrescente uma linha em [Módulos de ETL](#módulos-de-etl).
4. Se o módulo ler YAMLs, inclua a pasta deles em `_yaml_files()`; se definir DAGs no código, acrescente os `dag_id` a `CODE_DAG_IDS` ([tests/test_dag_integrity.py](tests/test_dag_integrity.py)). Rode `python -m pytest tests`.
