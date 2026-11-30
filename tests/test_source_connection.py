"""Connection de origem: o source.connectionName do YAML sempre tem precedência sobre a Variable.

- Geobank: connectionName > GEOBANK_CONNECTION > geobank_prod.
- Geoquímica: connectionName > GEOQUIMICA_CONNECTION; sem nenhum dos dois, a task falha.
"""
from unittest import mock

import pytest


def _source(**kwargs):
    from sgb.etl.geobank.models import GeobankSource

    return GeobankSource(schema="aflora", table="af_layer", **kwargs)


def test_yaml_connection_name_wins():
    source = _source(connectionName="oracle_do_yaml")

    with mock.patch("sgb.etl.geobank.models.get_geobank_connection", return_value="oracle_da_variable"):
        assert source.get_connection_name() == "oracle_do_yaml"

    assert "`oracle_do_yaml`" in "\n".join(source.doc_lines())


def test_without_connection_name_uses_variable():
    source = _source()

    with mock.patch("sgb.etl.geobank.models.get_geobank_connection", return_value="oracle_da_variable"):
        assert source.get_connection_name() == "oracle_da_variable"

    assert "GEOBANK_CONNECTION" in "\n".join(source.doc_lines())


def test_without_connection_name_nor_variable_uses_default():
    # conftest: Variable.get devolve o padrão (Variable não cadastrada)
    assert _source().get_connection_name() == "geobank_prod"


# --- Geoquímica ---

def _geoquimica_source(**kwargs):
    from sgb.etl.geoquimica.common.models import Coordinates, SourceETL

    return SourceETL(schema="degeo", table="tabela", geometryColumn=Coordinates(), **kwargs)


def test_geoquimica_yaml_connection_name_wins_over_variable():
    source = _geoquimica_source(connectionName="pg_do_yaml")

    with mock.patch("sgb.etl.geoquimica.common.models.get_geoquimica_connection", return_value="pg_da_variable"):
        assert source.get_connection_name() == "pg_do_yaml"

    assert "`pg_do_yaml`" in "\n".join(source.doc_lines())


def test_geoquimica_without_connection_name_uses_variable():
    source = _geoquimica_source()

    with mock.patch("sgb.etl.geoquimica.common.models.get_geoquimica_connection", return_value="pg_da_variable"):
        assert source.get_connection_name() == "pg_da_variable"

    assert "GEOQUIMICA_CONNECTION" in "\n".join(source.doc_lines())


def test_geoquimica_without_connection_name_nor_variable_fails():
    from airflow.exceptions import AirflowFailException

    # conftest: Variable.get devolve o padrão (aqui None, a Variable não tem padrão)
    with mock.patch("sgb.common.airflow.settings.Variable.get", return_value=None):
        with pytest.raises(AirflowFailException, match="GEOQUIMICA_CONNECTION"):
            _geoquimica_source().get_connection_name()
