"""Configurações do sgb vindas de Airflow Variables, num único lugar.

Convenção de nomes (<PREFIXO>_<ASSUNTO>[_CONNECTION]):
- GEOSGB_*     : comum a todos os pacotes (diretório temporário, SRID, nomes de colunas, Oracle, destinos DGM e DHT).
- GEOBANK_*    : específico do Geobank.
- GEOQUIMICA_* : específico da geoquímica.
- SIAGAS_*     : específico do Siagas.
Variables terminadas em _CONNECTION guardam o *nome* de uma Connection do Airflow.

As Variables são lidas em tempo de execução (dentro das tasks), nunca na importação do módulo, para não consultar
o banco do Airflow a cada parse das DAGs. Todas são opcionais: sem a Variable vale o padrão.
"""
from pathlib import Path
from typing import Optional

from airflow.models import Variable


def _get(name: str, default: str) -> str:
    """Lê uma Variable que sempre tem valor (há padrão)."""
    return Variable.get(name, default_var=default)


def _get_optional(name: str, default: Optional[str] = None) -> Optional[str]:
    """Lê uma Variable que pode não ter valor (o padrão é opcional)."""
    return Variable.get(name, default_var=default)


# --- Comum (GEOSGB_) ---

def get_temp_dir() -> Path:
    """GEOSGB_TEMP_DIR: raiz dos arquivos intermediários (bronze/silver)."""
    return Path(_get("GEOSGB_TEMP_DIR", "/tmp/geosgb"))


def parse_retention_days(value, origin: str = "GEOSGB_TEMP_RETENTION_DAYS") -> int:
    """Converte um número de dias de retenção: inteiro >= 1. Qualquer outro valor dispara ValueError citando a origem.

    O mínimo de 1 dia protege os arquivos de execuções em andamento (a camada bronze é separada por dia).
    """
    if isinstance(value, bool):
        raise ValueError(f"{origin} deve ser um inteiro >= 1, recebido: {value!r}")

    try:
        days = int(str(value).strip())
    except ValueError:
        raise ValueError(f"{origin} deve ser um inteiro >= 1, recebido: {value!r}")

    if days < 1:
        raise ValueError(f"{origin} deve ser um inteiro >= 1, recebido: {days}")

    return days


def get_temp_retention_days() -> int:
    """GEOSGB_TEMP_RETENTION_DAYS: dias que os arquivos de GEOSGB_TEMP_DIR são mantidos antes da limpeza (padrão 7)."""
    return parse_retention_days(_get("GEOSGB_TEMP_RETENTION_DAYS", "7"))


def get_default_srid() -> int:
    """GEOSGB_DEFAULT_SRID: SRID de destino (padrão 4674, SIRGAS 2000)."""
    return int(_get("GEOSGB_DEFAULT_SRID", "4674"))


def get_feature_id_field_name() -> str:
    """GEOSGB_FEATURE_ID_FIELD_NAME: nome da coluna de identificador no destino."""
    return _get("GEOSGB_FEATURE_ID_FIELD_NAME", "fid")


def get_geometry_field_name() -> str:
    """GEOSGB_GEOMETRY_FIELD_NAME: nome da coluna de geometria no destino."""
    return _get("GEOSGB_GEOMETRY_FIELD_NAME", "geometry")


def parse_chunksize(value, origin: str = "GEOSGB_READ_CHUNKSIZE") -> Optional[int]:
    """Converte um tamanho de bloco: vazio, None ou "None" (param renderizado) -> None; inteiro > 0 -> int.

    Qualquer outro valor dispara ValueError citando a origem (Variable, YAML ou param).
    """
    if value is None:
        return None

    if isinstance(value, bool):
        raise ValueError(f"{origin} deve ser vazio ou um inteiro positivo, recebido: {value!r}")

    if isinstance(value, int):
        chunksize = value
    else:
        text = str(value).strip()

        if text.lower() in ("", "none", "null"):
            return None

        try:
            chunksize = int(text)
        except ValueError:
            raise ValueError(f"{origin} deve ser vazio ou um inteiro positivo, recebido: {value!r}")

    if chunksize <= 0:
        raise ValueError(f"{origin} deve ser vazio ou um inteiro positivo, recebido: {chunksize}")

    return chunksize


def get_read_chunksize() -> Optional[int]:
    """GEOSGB_READ_CHUNKSIZE: vazia (padrão) lê cada tabela de origem de uma vez; um inteiro > 0 lê em blocos desse
    número de linhas, com cursor no servidor (ver sgb.common.airflow.providers.sql.functions.read_sql_in_chunks).
    É o último recurso: o param read_chunksize da DAG e o chunksize do YAML têm precedência."""
    return parse_chunksize(_get("GEOSGB_READ_CHUNKSIZE", ""))


def get_oracle_thick_mode() -> bool:
    """GEOSGB_ORACLE_THICK_MODE: True usa o Oracle Instant Client (thick); False usa o modo thin."""
    return _get("GEOSGB_ORACLE_THICK_MODE", "true").strip().lower() in ("true", "1", "yes", "sim")


def get_dgm_connection() -> str:
    """GEOSGB_DGM_CONNECTION: Connection Postgres de destino (DGM)."""
    return _get("GEOSGB_DGM_CONNECTION", "geosgb_dgm_homolog")


def get_dht_connection() -> str:
    """GEOSGB_DHT_CONNECTION: Connection Postgres de destino (DHT)."""
    return _get("GEOSGB_DHT_CONNECTION", "geosgb_dht_homolog")


# Bancos de destino aceitos em "to" (YAML da geoquímica e do Geobank)
DESTINATION_DATABASES = ("dgm", "dht")


def get_destination_connection(to: str) -> str:
    """Connection padrão do banco de destino: "dgm" (GEOSGB_DGM_CONNECTION) ou "dht" (GEOSGB_DHT_CONNECTION)."""
    getters = {"dgm": get_dgm_connection, "dht": get_dht_connection}

    if to not in getters:
        raise ValueError(f"Banco de destino deve ser um de {DESTINATION_DATABASES}, recebido: {to!r}")

    return getters[to]()


def get_opensearch_connection() -> str:
    """GEOSGB_OPENSEARCH_CONNECTION: Connection do OpenSearch."""
    return _get("GEOSGB_OPENSEARCH_CONNECTION", "opensearch_default")


# --- Geobank (GEOBANK_) ---

def get_geobank_connection() -> str:
    """GEOBANK_CONNECTION: Connection Oracle de origem do Geobank."""
    return _get("GEOBANK_CONNECTION", "geobank_prod")


# --- Geoquímica (GEOQUIMICA_) ---

def get_geoquimica_connection() -> Optional[str]:
    """GEOQUIMICA_CONNECTION: Connection de origem das DAGs da geoquímica cujo YAML não informa source.connectionName
    (o YAML tem precedência). Sem padrão: None se a Variable não existir."""
    return _get_optional("GEOQUIMICA_CONNECTION")


# --- Siagas (SIAGAS_) ---

def get_siagas_connection() -> str:
    """SIAGAS_CONNECTION: Connection SQL Server de origem do Siagas."""
    return _get("SIAGAS_CONNECTION", "siagas_default")
