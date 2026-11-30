"""Modelos base das configurações de ETL do sgb (geoquímica, Geobank, Siagas).

Cada módulo de ETL estende estas classes com os campos próprios. A regra de destino (Connection) e de leitura em
blocos (chunksize), e os params de disparo manual que as expõem, ficam aqui, num só lugar.

Fluxo numa DAG:

    etl_conf = MinhaConfig(...)                 # ou carregada de um YAML
    params = etl_conf.build_dag_params()        # calcula os params e troca os campos pelos templates
    @dag(..., params=params)                    # as tasks recebem etl_conf; o Airflow renderiza os templates

Na task, use etl.source.get_chunksize() e etl.destination.get_connection_name().
"""
from dataclasses import dataclass, field
from typing import Any, ClassVar, Literal, Optional, get_args

from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

from sgb.common.airflow.settings import get_destination_connection, get_read_chunksize, parse_chunksize


# Bancos de destino aceitos em destination.to
DestinationDatabase = Literal["dgm", "dht"]

# Templates gravados nos campos pelo build_dag_params; o Airflow os renderiza na execução com o valor do param.
# Funciona porque as classes declaram template_fields (o Airflow renderiza os template_fields de objetos passados
# às tasks).
DESTINATION_CONNECTION_TEMPLATE = "{{ params.destination_connection }}"
READ_CHUNKSIZE_TEMPLATE = "{{ params.read_chunksize }}"


@dataclass(kw_only=True)
class SourceConfig:
    """Origem dos dados. `chunksize` é o número de linhas por bloco na leitura (vazio = lê de uma vez)."""
    template_fields = ("chunksize",)

    schema: Optional[str] = None
    table: Optional[str] = None
    connectionName: Optional[str] = None
    chunksize: Optional[int] = None

    def __post_init__(self):
        parse_chunksize(self.chunksize, "source.chunksize")  # valida o valor do YAML

    def get_chunksize(self) -> Optional[int]:
        """Linhas por bloco: chunksize (já renderizado, se for template) ou, se não definido, a Variable
        GEOSGB_READ_CHUNKSIZE. None = lê de uma vez."""
        if self.chunksize is None:
            return get_read_chunksize()

        return parse_chunksize(self.chunksize, "source.chunksize")

    def doc_lines(self) -> list[str]:
        """Linhas (markdown) da origem no doc_md da DAG. As subclasses acrescentam os próprios campos."""
        return [f"- Tabela: `{self.schema}.{self.table}`"] if self.schema and self.table else []

    def param(self) -> dict:
        """Param `read_chunksize`. Padrão (calculado agora): chunksize, se informado; senão, GEOSGB_READ_CHUNKSIZE."""
        default = parse_chunksize(self.chunksize, "source.chunksize")

        if default is None:
            default = get_read_chunksize()

        return {
            "read_chunksize": Param(
                default=default,
                type=["null", "integer"],
                minimum=1,
                title="Leitura em blocos (linhas)",
                description="Número de linhas por bloco na leitura do banco de origem. Vazio: lê a tabela de uma vez.",
            )
        }


@dataclass(kw_only=True)
class DestinationConfig:
    """Destino dos dados. `to` escolhe o banco ("dgm" ou "dht") e, com ele, a Connection padrão."""
    template_fields = ("connectionName",)

    to: DestinationDatabase
    connectionName: Optional[str] = None
    schema: Optional[str] = None

    def __post_init__(self):
        accepted = get_args(DestinationDatabase)

        if self.to not in accepted:
            raise ValueError(f"destination.to deve ser um de {accepted}, recebido: {self.to!r}")

    def get_default_connection(self) -> str:
        """Connection padrão do banco em `to`: Variable GEOSGB_DGM_CONNECTION ou GEOSGB_DHT_CONNECTION (lida agora)."""
        return get_destination_connection(self.to)

    def get_connection_name(self) -> str:
        """Connection de destino: connectionName (já renderizado, se for template) ou, se vazio, a padrão de `to`."""
        conn_name = self.connectionName or self.get_default_connection()

        if "{{" in conn_name:
            raise AirflowFailException(f"Template de Connection não renderizado: {conn_name}")

        return conn_name

    def doc_lines(self) -> list[str]:
        """Linhas (markdown) do destino no doc_md da DAG. As subclasses acrescentam os próprios campos."""
        lines = [f"- Banco: {self.to.upper()} (Connection escolhida no param `destination_connection`)"]

        if self.schema:
            lines.append(f"- Schema: `{self.schema}`")

        return lines

    def param(self) -> dict:
        """Param `destination_connection`. Padrão (calculado agora): connectionName, se informado; senão, a Connection
        padrão de `to`."""
        return {
            "destination_connection": Param(
                default=self.connectionName or self.get_default_connection(),
                type="string",
                minLength=1,
                title="Connection de destino",
                description=f"Connection Postgres onde os dados serão gravados (padrão: banco {self.to.upper()}).",
            )
        }


@dataclass(kw_only=True)
class ETLConfig:
    """Configuração de uma DAG de ETL: identificação da DAG, origem e destino."""
    # Permite ao Airflow renderizar os templates de source e destination
    template_fields = ("source", "destination")
    # README do módulo, relativo a dags/sgb (citado no doc_md)
    readme: ClassVar[str] = "README.md"

    name: str  # dag_id
    schedule: Optional[str] = None
    description: Optional[str] = None
    tags: list[str] = field(default_factory=list)
    dagArgs: dict[str, Any] = field(default_factory=dict)
    source: SourceConfig = field(default_factory=SourceConfig)
    destination: DestinationConfig

    def doc_md(self) -> str:
        """Documentação da DAG exibida na interface do Airflow (doc_md), gerada a partir da configuração.

        Sem doc_md, o @dag usa o docstring da função da DAG. Não usa connectionName nem chunksize, que viram templates
        em build_dag_params, então pode ser chamado antes ou depois dele.
        """
        lines = [f"### {self.description or self.name}", "", "**Origem**", *self.source.doc_lines()]
        lines += ["", "**Destino**", *self.destination.doc_lines()]
        lines += [
            "",
            "**Params de disparo**",
            "- `destination_connection`: Connection de destino (padrão: `connectionName` do YAML ou a Connection do "
            "banco em `destination.to`).",
            "- `read_chunksize`: linhas por bloco na leitura da origem (vazio: lê de uma vez).",
            "",
            f"Documentação completa: `dags/sgb/{self.readme}`.",
        ]

        return "\n".join(lines)

    def build_dag_params(self) -> dict:
        """Params de disparo manual da DAG (`destination_connection` e `read_chunksize`).

        Calcula os padrões (valor do YAML ou Variable, lidos agora, no parse) e, em seguida, troca connectionName e
        chunksize pelos templates que leem os params na execução. Chame uma única vez, antes de criar a DAG.
        Precedência na execução: valor do disparo > valor do YAML > Variable.
        """
        params = {**self.destination.param(), **self.source.param()}

        self.destination.connectionName = DESTINATION_CONNECTION_TEMPLATE
        self.source.chunksize = READ_CHUNKSIZE_TEMPLATE

        return params
