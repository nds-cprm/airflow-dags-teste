"""Modelos da configuração do Geobank (um YAML por dataset em inputs/<pasta>/), sobre as classes base de sgb.common.airflow.models."""
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar

import yaml

from sgb.common.airflow.models import DestinationConfig, ETLConfig, SourceConfig


@dataclass(kw_only=True)
class GeobankSource(SourceConfig):
    """Feature class de origem no Oracle/ArcSDE. Herda connectionName, chunksize e get_chunksize()."""
    schema: str = field()  # obrigatório (anula o padrão None herdado)
    table: str = field()  # obrigatório (anula o padrão None herdado)

    def doc_lines(self) -> list[str]:
        return [f"- Feature class (Oracle/ArcSDE): `{self.schema}.{self.table}`", "- Connection: Variable `GEOBANK_CONNECTION`"]


@dataclass(kw_only=True)
class GeobankDestination(DestinationConfig):
    """Tabela de destino no Postgres. Herda to, connectionName, get_connection_name() e param()."""
    schema: str = field()  # obrigatório (anula o padrão None herdado)
    table: str = field()  # obrigatório (anula o padrão None herdado)

    def doc_lines(self) -> list[str]:
        return [*super().doc_lines(), f"- Tabela: `{self.table}` (carga total: TRUNCATE + insert)"]


@dataclass(kw_only=True)
class GeobankETLConfig(ETLConfig):
    """Configuração de uma DAG do Geobank (um YAML em inputs/, mesmo formato da geoquímica)."""
    readme: ClassVar[str] = "etl/geobank/README.md"

    source: GeobankSource
    destination: GeobankDestination

    @classmethod
    def from_yaml(cls, config_file) -> "GeobankETLConfig":
        """Lê um YAML no formato da geoquímica (campos da DAG na raiz; source e destination dentro de `etl`).
        Campos faltando ou inválidos falham na importação com mensagem clara."""
        config_file = Path(config_file)

        with open(config_file, "r") as f:
            data = yaml.safe_load(f) or {}

        try:
            etl = data.pop("etl")
            source = GeobankSource(**etl.pop("source"))
            destination = GeobankDestination(**etl.pop("destination"))

            return cls(source=source, destination=destination, **data)

        except KeyError as e:
            raise ValueError(f"YAML do Geobank inválido ({config_file.name}): falta a chave {e}") from e

        except (TypeError, ValueError) as e:
            raise ValueError(f"YAML do Geobank inválido ({config_file.name}): {e}") from e
