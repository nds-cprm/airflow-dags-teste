"""Teste de integridade das DAGs do sgb: importação e convenções (ver README.md, "Convenções").

Rodar a partir de dags/sgb:  python -m pytest tests
"""
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

from conftest import SGB_DIR


# DAGs de ETL definidas no código (as demais vêm de YAML)
CODE_DAG_IDS = {"siagas"}

# DAGs de manutenção (sem os params de ETL)
MAINTENANCE_DAG_IDS = {"geosgb_limpeza_temp"}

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
ETL_DAG_IDS = sorted(set(_yaml_dag_ids()) | CODE_DAG_IDS)
EXPECTED_DAG_IDS = sorted(set(ETL_DAG_IDS) | MAINTENANCE_DAG_IDS)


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
    unexpected = set(dagbag.dag_ids) - set(EXPECTED_DAG_IDS)

    assert not unexpected, f"DAGs que não vêm de YAML nem estão em CODE_DAG_IDS/MAINTENANCE_DAG_IDS: {sorted(unexpected)}"


# --- Convenções de cada DAG ---

@pytest.fixture(params=EXPECTED_DAG_IDS)
def dag(request, dagbag):
    dag_id = request.param

    if dag_id not in dagbag.dags:
        pytest.fail(f"DAG {dag_id} não foi carregada (ver test_no_import_errors)")

    return dagbag.dags[dag_id]


def test_dag_has_tags(dag):
    assert dag.tags, f"{dag.dag_id}: DAG sem tags"


def test_dag_has_documentation(dag):
    """description (lista de DAGs) e doc_md (página da DAG). Sem doc_md, o @dag usa o docstring da função."""
    assert dag.description, f"{dag.dag_id}: sem description (preencha no YAML)"
    assert dag.doc_md and dag.doc_md.strip(), f"{dag.dag_id}: sem doc_md"
    assert "_summary_" not in dag.doc_md, f"{dag.dag_id}: doc_md com texto de modelo (_summary_)"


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
    if dag.dag_id in MAINTENANCE_DAG_IDS:
        pytest.skip("DAG de manutenção: sem os params de ETL")

    missing = REQUIRED_PARAMS - set(dag.params.keys())

    assert not missing, f"{dag.dag_id}: params ausentes: {missing}"


def test_dag_is_serializable(dag):
    """O scheduler e o webserver trabalham com a DAG serializada: falhas aqui só apareceriam no Airflow."""
    from airflow.serialization.serialized_objects import SerializedDAG

    SerializedDAG.from_dict(SerializedDAG.to_dict(dag))


# --- Custo do parse ---

# Pacotes pesados que não podem ser carregados no parse das DAGs: importe-os dentro das tasks/funções.
# (O scheduler reimporta cada arquivo de DAG periodicamente; o Airflow em si já está carregado.)
HEAVY_MODULES = ("pandas", "geopandas", "shapely", "pyproj", "pyarrow", "numpy", "oracledb", "pymssql", "opensearchpy")

_PARSE_PROBE = """
import importlib.util, json, sys
sys.path.insert(0, sys.argv[1])
from airflow.models import Variable
Variable.get = staticmethod(lambda key, default_var=None, **kwargs: default_var)
import airflow.decorators, airflow.models  # base: o que o processo de parse já tem carregado
heavy = sys.argv[2].split(",")
before = {m for m in heavy if m in sys.modules}
result = {}
for path in sys.argv[3:]:
    spec = importlib.util.spec_from_file_location("dag_" + str(len(result)), path)
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
    loaded = sorted(m for m in heavy if m in sys.modules and m not in before)
    result[path] = loaded
    before.update(loaded)
print(json.dumps(result))
"""


def test_dag_parse_does_not_import_heavy_modules():
    """Roda num processo separado (a DagBag da sessão já carregou tudo) e atribui cada pacote ao primeiro arquivo
    que o carregou."""
    import json
    import subprocess
    import sys

    dag_files = sorted(str(p) for p in SGB_DIR.glob("**/*.dag.py") if "tests" not in p.parts)
    proc = subprocess.run(
        [sys.executable, "-c", _PARSE_PROBE, str(SGB_DIR.parent), ",".join(HEAVY_MODULES), *dag_files],
        capture_output=True, text=True, check=False,
    )

    assert proc.returncode == 0, f"Falha ao importar as DAGs:\n{proc.stderr[-3000:]}"

    loaded = {Path(path).relative_to(SGB_DIR).as_posix(): mods for path, mods in json.loads(proc.stdout.splitlines()[-1]).items() if mods}

    assert not loaded, f"Pacotes pesados carregados no parse (importe-os dentro das funções): {loaded}"
