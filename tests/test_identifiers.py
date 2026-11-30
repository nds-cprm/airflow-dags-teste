"""Testes de sgb.common.sqlalchemy.identifiers (nomes citados no SQL montado como texto)."""
from pathlib import Path

import pytest
import yaml
from sqlalchemy.dialects import oracle, postgresql

from conftest import SGB_DIR
from sgb.common.sqlalchemy.identifiers import qualified_name, quote_identifier, split_qualified_name


PG = postgresql.dialect()
ORA = oracle.dialect()


@pytest.mark.parametrize("schema, name, expected", [
    ("geoquimica", "solo_amostras", "geoquimica.solo_amostras"),  # nome simples: sai igual
    (None, "solo_amostras", "solo_amostras"),
    ("MeuSchema", "Tabela X", '"MeuSchema"."Tabela X"'),         # maiúsculas e espaço: citados
    ("public", 'a"b', 'public."a""b"'),                           # aspas escapadas
    ("public", "user", 'public."user"'),                          # palavra reservada
    ("public", "x; DROP TABLE y", 'public."x; DROP TABLE y"'),    # vira um nome só, não um comando
])
def test_qualified_name_postgres(schema, name, expected):
    assert qualified_name(PG, schema, name) == expected


def test_oracle_keeps_reflected_lowercase_names_unquoted():
    """O SQLAlchemy normaliza os nomes do Oracle para minúsculas na reflexão; citá-los quebraria a consulta."""
    assert qualified_name(ORA, "aflora", "af_layer") == "aflora.af_layer"
    assert quote_identifier(ORA, "shape") == "shape"


def test_empty_name_fails():
    with pytest.raises(ValueError):
        quote_identifier(PG, "")


@pytest.mark.parametrize("value, expected", [
    ("arcgis.solo_amostras", ("arcgis", "solo_amostras")),
    ("solo_amostras", ("public", "solo_amostras")),
])
def test_split_qualified_name(value, expected):
    assert split_qualified_name(value, default_schema="public") == expected


def test_yaml_names_do_not_change():
    """Os nomes dos YAMLs atuais são simples: o SQL gerado é o mesmo de antes da citação."""
    changed = []

    for f in sorted(SGB_DIR.glob("etl/*/inputs/*/*.yaml")):
        etl = yaml.safe_load(f.read_text())["etl"]
        src, dst = etl["source"], etl["destination"]
        pairs = [(src["schema"], src["table"]), (dst["schema"], dst.get("table") or dst["surveyTable"]["name"])]
        pairs += [split_qualified_name(m, "public") for m in dst.get("matViews") or []]
        changed += [(f.name, s, n) for s, n in pairs if qualified_name(PG, s, n) != f"{s}.{n}"]

    assert not changed, f"Nomes que passariam a ser citados (case-sensitive) no SQL: {changed}"
