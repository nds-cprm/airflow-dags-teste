"""Testes da partição do bronze pela data da execução (get_run_date / get_bronze_out_dir)."""
from datetime import date
from unittest import mock

import pendulum
import pytest


def test_run_date_uses_data_interval_end():
    """Agendamento mensal: o ds (início do intervalo) é o mês anterior; a partição usa o fim do intervalo."""
    from sgb.common.utils.medallion import get_run_date

    context = {
        "logical_date": pendulum.datetime(2026, 11, 5, 2, tz="UTC"),
        "data_interval_end": pendulum.datetime(2026, 12, 5, 2, tz="UTC"),
    }

    assert get_run_date(context) == date(2026, 12, 5)


def test_run_date_falls_back_to_logical_date():
    from sgb.common.utils.medallion import get_run_date

    assert get_run_date({"logical_date": pendulum.datetime(2026, 11, 29, 15, tz="UTC")}) == date(2026, 11, 29)


def test_run_date_uses_airflow_timezone():
    """23h de 29/11 em São Paulo já é 30/11 em UTC: a data segue o default_timezone do Airflow."""
    from sgb.common.utils import medallion

    context = {"data_interval_end": pendulum.datetime(2026, 11, 29, 23, tz="America/Sao_Paulo")}

    with mock.patch("airflow.settings.TIMEZONE", pendulum.timezone("UTC")):
        assert medallion.get_run_date(context) == date(2026, 11, 30)

    with mock.patch("airflow.settings.TIMEZONE", pendulum.timezone("America/Sao_Paulo")):
        assert medallion.get_run_date(context) == date(2026, 11, 29)


def test_run_date_without_context_fails():
    from sgb.common.utils.medallion import get_run_date

    with pytest.raises(ValueError):
        get_run_date({})


def test_bronze_out_dir_uses_run_date(tmp_path):
    from sgb.common.utils import medallion

    with mock.patch.object(medallion, "get_temp_dir", return_value=tmp_path):
        out = medallion.get_bronze_out_dir("aflora", date(2026, 12, 5))

    assert out == tmp_path / "bronze" / "aflora" / "2026" / "12" / "05"
    assert out.is_dir()
