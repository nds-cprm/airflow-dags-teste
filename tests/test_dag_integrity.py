"""Teste de integridade das DAGs do sgb: importação e convenções (ver README.md, "Convenções").

Rodar a partir de dags/sgb:  python -m pytest tests
"""
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

from conftest import SGB_DIR


# DAGs definidas no código (as demais vêm de YAML)
CODE_DAG_IDS = {"siagas"}

# Params de disparo criados por ETLConfig.build_dag_params()
REQUIRED_PARAMS = {"destination_connection", "read_chunksize"}


def _yaml_files() -> list[tuple[str, Path]]:
    """(dag_id, YAML) dos YAMLs que geram DAGs (geoquímica e Geobank)."""
    files = [
        *SGB_DIR.glob("etl/geoquimica/inputs/*/*.yaml"),
        *SGB_DIR.glob("etl/geobank/inputs/*/*.yaml"),
    ]

    return [(yaml.safe_load(f.read_text())["name"], f) for f in sorted(files)]


def _yaml_dag_ids() -> dict[str, Path]:
    return dict(_yaml_files())


# Todas as DAGs esperadas, conhecidas sem importar as DAGs (parametriza os testes por DAG)
EXPECTED_DAG_IDS = sorted(set(_yaml_dag_ids()) | CODE_DAG_IDS)


# --- Importação ---

def test_no_import_errors(dagbag):
    errors = "\n\n".join(f"{path}:\n{error}" for path, error in dagbag.import_errors.items())

    assert not dagbag.import_errors, f"Erros de importação:\n{errors}"


def test_every_yaml_generates_a_dag(dagbag):
    expected = _yaml_dag_ids()
    missing = {dag_id: path.relative_to(SGB_DIR).as_posix() for dag_id, path in expected.items() if dag_id not in dagbag.dags}

    assert not missing, f"YAMLs sem DAG correspondente: {missing}"


def test_yaml_names_are_unique():
    names = [name for name, _ in _yaml_files()]
    duplicated = sorted({name for name in names if names.count(name) > 1})

    assert not duplicated, f"YAMLs com o mesmo name (dag_id duplicado; um sobrescreve o outro): {duplicated}"


def test_no_unexpected_dags(dagbag):
    unexpected = set(dagbag.dag_ids) - set(_yaml_dag_ids()) - CODE_DAG_IDS

    assert not unexpected, f"DAGs que não vêm de YAML nem estão em CODE_DAG_IDS: {sorted(unexpected)}"


# --- Convenções de cada DAG ---

@pytest.fixture(params=EXPECTED_DAG_IDS)
def dag(request, dagbag):
    dag_id = request.param

    if dag_id not in dagbag.dags:
        pytest.fail(f"DAG {dag_id} não foi carregada (ver test_no_import_errors)")

    return dagbag.dags[dag_id]


def test_dag_has_tags(dag):
    assert dag.tags, f"{dag.dag_id}: DAG sem tags"


def test_dag_owner(dag):
    owners = {task.owner for task in dag.tasks}

    assert owners == {"digeop"}, f"{dag.dag_id}: owner deve vir do default_args (digeop), encontrado: {owners}"


def test_dag_defaults(dag):
    """dag_defaults de common/airflow/defaults.py (o dagArgs do YAML pode sobrescrever, mas hoje nenhum o faz)."""
    from sgb.common.airflow.defaults import START_DATE

    assert dag.catchup is False, f"{dag.dag_id}: catchup deve ser False"
    assert dag.max_active_runs == 1, f"{dag.dag_id}: max_active_runs deve ser 1"
    assert dag.start_date == START_DATE, f"{dag.dag_id}: start_date deve ser o fixo ({START_DATE}), encontrado {dag.start_date}"


def test_tasks_have_retries_and_timeout(dag):
    for task in dag.tasks:
        assert task.retries >= 1, f"{dag.dag_id}.{task.task_id}: sem retry"
        assert isinstance(task.execution_timeout, timedelta), f"{dag.dag_id}.{task.task_id}: sem execution_timeout"


def test_dag_has_trigger_params(dag):
    missing = REQUIRED_PARAMS - set(dag.params.keys())

    assert not missing, f"{dag.dag_id}: params ausentes: {missing}"


def test_dag_is_serializable(dag):
    """O scheduler e o webserver trabalham com a DAG serializada: falhas aqui só apareceriam no Airflow."""
    from airflow.serialization.serialized_objects import SerializedDAG

    SerializedDAG.from_dict(SerializedDAG.to_dict(dag))
