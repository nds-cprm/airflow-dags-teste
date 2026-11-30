"""Connection de origem do Geobank: source.connectionName do YAML > Variable GEOBANK_CONNECTION > geobank_prod."""
from unittest import mock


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
