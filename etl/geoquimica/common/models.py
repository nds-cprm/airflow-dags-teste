import yaml

from dataclasses import dataclass, field
from typing import ClassVar, Optional, Sequence, Union
from warnings import warn

from sgb.common.airflow.models import DestinationConfig, ETLConfig, SourceConfig
from sgb.common.airflow.settings import get_geoquimica_connection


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
class SourceETL(SourceConfig):
    """Origem da geoquímica. Herda connectionName, chunksize e get_chunksize() de SourceConfig."""
    schema: str = field()  # obrigatório (anula o padrão None herdado)
    table: str = field()  # obrigatório (anula o padrão None herdado)
    geometryColumn: Coordinates
    primaryKeyColumn: str = "objectid"
    timestampColumn: Sequence[TimestampColumn] = ()
    weightColumns: Optional[Sequence[str]] = ()

    def get_connection_name(self) -> str:
        """Connection de origem: connectionName do YAML ou, se vazio, a Variable GEOQUIMICA_CONNECTION (lida na
        execução). Sem nenhum dos dois, falha sem retry."""
        from airflow.exceptions import AirflowFailException

        conn_name = self.connectionName or get_geoquimica_connection()

        if not conn_name:
            raise AirflowFailException(
                "Connection de origem não definida: informe source.connectionName no YAML ou a Variable GEOQUIMICA_CONNECTION"
            )

        return conn_name

    def doc_lines(self) -> list[str]:
        connection = f"`{self.connectionName}`" if self.connectionName else "Variable `GEOQUIMICA_CONNECTION`"
        return [
            *super().doc_lines(),
            f"- Connection: {connection}",
            f"- Coordenadas: `{self.geometryColumn.xColumn}`/`{self.geometryColumn.yColumn}` (EPSG:{self.geometryColumn.srid})",
        ]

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
class DestinationETL(DestinationConfig):
    """Destino da geoquímica. Herda to, connectionName, get_connection_name() e param() de DestinationConfig."""
    schema: str = field()  # obrigatório (anula o padrão None herdado)
    surveyTable: SurveyTable
    assayTable: AssayTable
    weightTable: Optional[AssayTable] = None
    matViews: Sequence[str] = ()

    def doc_lines(self) -> list[str]:
        lines = [*super().doc_lines(), f"- Amostras: `{self.surveyTable.name}`", f"- Análises: `{self.assayTable.name}`"]

        if self.weightTable:
            lines.append(f"- Pesagem: `{self.weightTable.name}`")

        if self.matViews:
            lines.append("- Materialized views atualizadas: " + ", ".join(f"`{m}`" for m in self.matViews))

        return lines

@dataclass(kw_only=True)
class GeoquimicaETLConfig(ETLConfig):
    """Configuração de uma DAG da geoquímica, carregada de um YAML (from_yaml).

    Herda de ETLConfig os campos da DAG (name, schedule, description, tags, dagArgs) e build_dag_params().
    """
    readme: ClassVar[str] = "etl/geoquimica/README.md"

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
