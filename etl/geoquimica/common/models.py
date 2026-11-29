import yaml

from dataclasses import dataclass, field
from typing import Any, Literal, Optional, Sequence, Union, get_args
from warnings import warn

from sgb.common.airflow.settings import get_dgm_connection, get_dht_connection, get_read_chunksize, parse_chunksize


# Bancos de destino aceitos em destination.to
DestinationDatabase = Literal["dgm", "dht"]


@dataclass(kw_only=True)
class Coordinates:
    xColumn: str = "longitude"
    yColumn: str = "latitude"
    srid: int = 4674

@dataclass(kw_only=True)
class TimestampColumn:
    name: str = "data_de_analise"
    format: str = "%d/%m/%Y"

@dataclass(kw_only=True)
class SourceETL:
    # chunksize pode virar o template "{{ params.read_chunksize }}" (definido pela DAG), renderizado pelo Airflow
    template_fields = ("chunksize",)

    schema: str
    table: str
    geometryColumn: Coordinates
    primaryKeyColumn: str = "objectid"
    connectionName: Optional[str] = None
    timestampColumn: Sequence[TimestampColumn] = ()
    weightColumns: Optional[Sequence[str]] = ()
    chunksize: Optional[int] = None  # linhas por bloco na leitura da origem; vazio = lê de uma vez

    def __post_init__(self):
        parse_chunksize(self.chunksize, "etl.source.chunksize")  # valida o valor do YAML

    def get_chunksize(self) -> Optional[int]:
        """Tamanho dos blocos de leitura: chunksize (já renderizado, se for template) ou, se não definido,
        a Variable GEOSGB_READ_CHUNKSIZE. None = lê a tabela de uma vez."""
        if self.chunksize is None:
            return get_read_chunksize()

        return parse_chunksize(self.chunksize, "etl.source.chunksize")

@dataclass(kw_only=True)
class SurveyTable:
    name: str
    primaryKeyColumn: str = "fid"
    geometryColumn: str = "geometry"

@dataclass(kw_only=True)
class AssayTable:
    name: str
    indexColumns: Sequence[str] = (
        "amostra",
        "analito"
    )
    valueColumn: Union[str, Sequence[str]] = "valor"
    excludedColumns: Sequence[str] = (
        "globalid",
        "lote",
        "ra",
        "metodo",
        "created_user",
        "created_date",
        "last_edited_user",
        "last_edited_date"
    )

@dataclass(kw_only=True)
class DestinationETL:
    # connectionName é definido pela DAG (não pelo YAML) e pode ser um template Jinja, como
    # "{{ params.destination_connection }}": o Airflow renderiza os template_fields de objetos passados às tasks.
    template_fields = ("connectionName",)

    to: DestinationDatabase  # banco de destino: "dgm" ou "dht"
    connectionName: Optional[str] = None
    schema: str
    surveyTable: SurveyTable
    assayTable: AssayTable
    weightTable: Optional[AssayTable] = None
    matViews: Sequence[str] = ()

    def __post_init__(self):
        accepted = get_args(DestinationDatabase)

        if self.to not in accepted:
            raise ValueError(f"destination.to deve ser um de {accepted}, recebido: {self.to!r}")

    def get_default_connection(self) -> str:
        """Connection padrão do banco em `to`: Variable GEOSGB_DGM_CONNECTION ou GEOSGB_DHT_CONNECTION (lida agora)."""
        getters = {"dgm": get_dgm_connection, "dht": get_dht_connection}

        return getters[self.to]()

    def get_connection_name(self) -> str:
        """Connection de destino: connectionName (definida pela DAG, já renderizada) ou, se vazia, a padrão de `to`."""
        conn_name = self.connectionName or self.get_default_connection()

        assert "{{" not in conn_name, f"Template de Connection não renderizado: {conn_name}"

        return conn_name

@dataclass(kw_only=True)
class GeoquimicaETLConfig:
    """
    _summary_
    """
    # Permite ao Airflow renderizar os templates de source e destination (ver SourceETL e DestinationETL)
    template_fields = ("source", "destination")

    name: str
    schedule: Optional[str] = None
    description: Optional[str] = None
    tags: list[str] = field(default_factory=list)
    dagArgs: dict[str, Any] = field(default_factory=dict)
    source: SourceETL
    destination: DestinationETL

    @classmethod
    def from_yaml(cls, config_file):
        with open(config_file, 'r') as file:
            data = yaml.safe_load(file)
        
        etl = data.pop("etl")

        # Source ETL
        source = etl.pop("source")
        coordinates = Coordinates(**source.pop("geometryColumn"))
        timestamp_col = [TimestampColumn(**i) for i in source.pop("timestampColumn", None) or []]
        source = SourceETL(geometryColumn=coordinates, timestampColumn=timestamp_col, **source)

        # Destination ETL
        destination = etl.pop("destination")
        survey_table = SurveyTable(**destination.pop("surveyTable"))
        assay_table = AssayTable(**destination.pop("assayTable"))

        try:
            weight_table = AssayTable(**destination.pop("weightTable"))
            
        except KeyError:
            warn("Weight table not exists")
            weight_table = None

        # matViews ausente ou vazio no YAML: nenhuma materialized view para atualizar
        destination["matViews"] = tuple(destination.get("matViews") or ())
        destination = DestinationETL(surveyTable=survey_table, assayTable=assay_table, weightTable=weight_table, **destination)

        return cls(source=source, destination=destination, **data)


    
    
