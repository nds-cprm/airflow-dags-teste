import yaml

from dataclasses import dataclass, field
from typing import Any, Optional, Sequence, Union
from warnings import warn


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
    schema: str
    table: str
    geometryColumn: Coordinates
    primaryKeyColumn: str = "objectid"
    connectionName: Optional[str] = None
    timestampColumn: Sequence[TimestampColumn] = ()
    weightColumns: Optional[Sequence[str]] = ()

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
    connectionName: Optional[str] = None
    schema: str
    surveyTable: SurveyTable
    assayTable: AssayTable
    weightTable: Optional[AssayTable] = None
    matViews: Sequence[str] = ()

@dataclass(kw_only=True)
class GeoquimicaETLConfig:
    """
    _summary_
    """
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


    
    
