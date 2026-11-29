"""Params de disparo manual compartilhados pelas DAGs do sgb."""
from typing import Optional

from airflow.models.param import Param

from sgb.common.airflow.settings import get_destination_connection, get_read_chunksize, parse_chunksize


# Templates que as tasks recebem; o Airflow os renderiza na execução com o valor do param
READ_CHUNKSIZE_TEMPLATE = "{{ params.read_chunksize }}"
DESTINATION_CONNECTION_TEMPLATE = "{{ params.destination_connection }}"


def etl_params(to: str, connection: Optional[str] = None, chunksize=None) -> dict:
    """Params de disparo manual comuns a todas as DAGs de ETL do sgb.

    - destination_connection: Connection Postgres onde a DAG grava. Padrão: `connection` (connectionName do YAML) ou,
      sem ele, a Connection padrão do banco em `to` (Variable GEOSGB_DGM_CONNECTION ou GEOSGB_DHT_CONNECTION).
    - read_chunksize: linhas por bloco na leitura da origem (vazio = lê de uma vez). Padrão: `chunksize` (do YAML) ou,
      sem ele, a Variable GEOSGB_READ_CHUNKSIZE.

    Os padrões são calculados no parse da DAG. Precedência na execução: valor do disparo > valor do YAML > Variable.
    As tasks recebem os valores pelos templates DESTINATION_CONNECTION_TEMPLATE e READ_CHUNKSIZE_TEMPLATE.
    """
    default_chunksize: Optional[int] = parse_chunksize(chunksize, "chunksize do YAML")

    if default_chunksize is None:
        default_chunksize = get_read_chunksize()

    return {
        "destination_connection": Param(
            default=connection or get_destination_connection(to),
            type="string",
            minLength=1,
            title="Connection de destino",
            description=f"Connection Postgres onde os dados serão gravados (padrão: banco {to.upper()}).",
        ),
        "read_chunksize": Param(
            default=default_chunksize,
            type=["null", "integer"],
            minimum=1,
            title="Leitura em blocos (linhas)",
            description="Número de linhas por bloco na leitura do banco de origem. Vazio: lê a tabela de uma vez.",
        ),
    }
