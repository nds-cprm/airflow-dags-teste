"""Modelos da configuração do Geobank (geobank.yaml), sobre as classes base de sgb.common.airflow.models."""
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from sgb.common.airflow.models import DestinationConfig, ETLConfig, SourceConfig


@dataclass(kw_only=True)
class GeobankSource(SourceConfig):
    """Feature class de origem no Oracle/ArcSDE. Herda connectionName, chunksize e get_chunksize()."""
    schema: str = field()  # obrigatório (anula o padrão None herdado)
    table: str = field()  # obrigatório (anula o padrão None herdado)


@dataclass(kw_only=True)
class GeobankDestination(DestinationConfig):
    """Tabela de destino no Postgres. Herda to, connectionName, get_connection_name() e param()."""
    schema: str = field()  # obrigatório (anula o padrão None herdado)
    table: str = field()  # obrigatório (anula o padrão None herdado)


@dataclass(kw_only=True)
class GeobankETLConfig(ETLConfig):
    """Configuração de uma DAG do Geobank (um item de `datasets` no geobank.yaml)."""
    source: GeobankSource
    destination: GeobankDestination

    @classmethod
    def from_dict(cls, data: dict) -> "GeobankETLConfig":
        """Cria a configuração a partir de um item do YAML; campos faltando ou inválidos falham com mensagem clara."""
        data = dict(data)
        name = data.get("name", "<sem name>")

        try:
            source = GeobankSource(**data.pop("source"))
            destination = GeobankDestination(**data.pop("destination"))

            return cls(source=source, destination=destination, **data)

        except (KeyError, TypeError, ValueError) as e:
            raise ValueError(f"Dataset do Geobank inválido ({name}): {e}") from e

    @classmethod
    def load_yaml(cls, config_file) -> list["GeobankETLConfig"]:
        """Lê todos os datasets do YAML (chave `datasets`)."""
        with open(Path(config_file), "r") as f:
            datasets = (yaml.safe_load(f) or {}).get("datasets") or []

        return [cls.from_dict(item) for item in datasets]
