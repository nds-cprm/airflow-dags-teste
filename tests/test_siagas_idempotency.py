"""Siagas: a reexecução substitui o arquivo do bronze (antes, um arquivo existente impedia a gravação)."""
from unittest import mock

import pendulum
import pytest


def _run(tmp_path, data):
    from sgb.common.airflow.models import DestinationConfig, ETLConfig, SourceConfig
    from sgb.etl.siagas import functions

    etl = ETLConfig(name="siagas", source=SourceConfig(), destination=DestinationConfig(to="dht"))
    hook = mock.MagicMock()
    hook.get_pandas_df.return_value = data.copy()

    with mock.patch.object(functions, "_get_mssql_hook", return_value=hook), \
         mock.patch("sgb.common.utils.medallion.get_temp_dir", return_value=tmp_path), \
         mock.patch("sgb.common.airflow.settings.get_read_chunksize", return_value=None):
        return functions.extract_data_from_siagas(etl, data_interval_end=pendulum.datetime(2026, 11, 29, 12, tz="UTC"))


def _data(n):
    import pandas as pd

    return pd.DataFrame({
        "IDT_PONTO": range(1, n + 1),
        "LONGITUDE": [-50.0] * n,
        "LATITUDE": [-10.0] * n,
        "UF": ["GO"] * n,
    })


def test_rerun_overwrites_bronze_file(tmp_path):
    import geopandas as gpd

    first = _run(tmp_path, _data(2))
    second = _run(tmp_path, _data(5))   # mesma execução refeita, com dados novos na origem

    assert first["main"]["name"] == second["main"]["name"]
    assert first["main"]["hash"] != second["main"]["hash"]
    assert len(gpd.read_parquet(second["main"]["name"])) == 5


def test_failed_write_keeps_previous_file(tmp_path):
    import geopandas as gpd

    path = _run(tmp_path, _data(2))["main"]["name"]

    def partial_write(self, target, *args, **kwargs):
        # Grava um arquivo pela metade e falha, como num disco cheio no meio da gravação
        with open(target, "wb") as f:
            f.write(b"PAR1 incompleto")
        raise OSError("disco cheio")

    with mock.patch.object(gpd.GeoDataFrame, "to_parquet", partial_write):
        with pytest.raises(OSError):
            _run(tmp_path, _data(5))

    assert len(gpd.read_parquet(path)) == 2
    leftovers = [p.name for p in (tmp_path / "bronze").rglob("*.tmp")]
    assert not leftovers, f"Temporários deixados para trás: {leftovers}"
