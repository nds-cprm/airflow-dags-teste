"""Params de disparo manual compartilhados pelas DAGs do sgb."""
from typing import Optional

from airflow.models.param import Param

from sgb.common.airflow.settings import get_read_chunksize, parse_chunksize


# Template que as tasks recebem; o Airflow o renderiza na execução com o valor do param
READ_CHUNKSIZE_TEMPLATE = "{{ params.read_chunksize }}"


def read_chunksize_params(yaml_chunksize=None) -> dict:
    """Param `read_chunksize`: tamanho dos blocos de leitura da origem (vazio = lê a tabela de uma vez).

    O padrão, calculado no parse da DAG, é o chunksize do YAML, se informado; senão, a Variable GEOSGB_READ_CHUNKSIZE.
    Precedência na execução: valor do disparo > chunksize do YAML > Variable.
    """
    default: Optional[int] = parse_chunksize(yaml_chunksize, "chunksize do YAML")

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
