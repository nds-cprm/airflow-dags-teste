"""Fixtures dos testes do sgb.

Isolamento do ambiente local:
- Banco: os testes usam um SQLite temporário, criado na sessão (nunca o airflow.db do AIRFLOW_HOME). Ele é
  necessário porque serializar uma DAG com DatasetAlias (Geobank) consulta o banco.
- Variables: Variable.get devolve o padrão (default_var), o mesmo valor que as DAGs usam quando a Variable não
  existe. Assim o resultado não depende das Variables cadastradas na máquina.
"""
import atexit
import os
import shutil
import sys
import tempfile
from pathlib import Path
from unittest import mock

# Antes de qualquer import do Airflow: a configuração do banco é lida na importação
_TEST_DB_DIR = tempfile.mkdtemp(prefix="sgb-tests-")
atexit.register(shutil.rmtree, _TEST_DB_DIR, ignore_errors=True)
os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = f"sqlite:///{_TEST_DB_DIR}/airflow.db"
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"

import pytest


SGB_DIR = Path(__file__).resolve().parents[1]
DAGS_DIR = SGB_DIR.parent

# Imports absolutos a partir de dags/ (from sgb.common...), como no Airflow
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))


def _variable_default(key, default_var=None, deserialize_json=False):
    if default_var is None:
        raise KeyError(f"Variable {key} sem padrão: os testes não leem o banco do Airflow")

    return default_var


@pytest.fixture(scope="session")
def dagbag():
    """DagBag com todas as DAGs do sgb, carregada uma vez por sessão."""
    from airflow.models import DagBag, Variable
    from airflow.utils.db import initdb

    initdb()  # cria as tabelas no SQLite temporário

    with mock.patch.object(Variable, "get", side_effect=_variable_default):
        yield DagBag(dag_folder=str(SGB_DIR), include_examples=False)
