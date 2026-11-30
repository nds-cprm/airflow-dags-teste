"""URI do Dataset gravado pelo Geobank: porta 5432 quando a Connection não tem porta (formato AIP-60)."""
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize("port, expected_port", [(None, 5432), (6432, 6432)])
def test_postgres_dataset_uri_port(port, expected_port):
    from sgb.common.airflow.providers.postgres.functions import postgres_dataset_uri

    conn = SimpleNamespace(host="db.local", port=port, schema="dgm")

    assert postgres_dataset_uri(conn, "geobank", "aflora_layer") == f"postgres://db.local:{expected_port}/dgm/geobank/aflora_layer"


def test_postgres_dataset_uri_is_aip60_compliant():
    # O Airflow normaliza a URI e emite o aviso de AIP-60 se ela não for válida
    import warnings

    from airflow.datasets import Dataset
    from sgb.common.airflow.providers.postgres.functions import postgres_dataset_uri

    conn = SimpleNamespace(host="db.local", port=None, schema="dgm")

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        Dataset(postgres_dataset_uri(conn, "geobank", "aflora_layer"))
