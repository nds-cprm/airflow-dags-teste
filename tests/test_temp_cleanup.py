"""Testes da limpeza de GEOSGB_TEMP_DIR (cleanup_temp_dir) e da Variable de retenção."""
import os
from datetime import datetime, timedelta

import pytest


# Imports do sgb dentro das funções (como nos demais testes): importar o Airflow na coleta dos testes traz avisos de
# depreciação das bibliotecas para o relatório.
def cleanup_temp_dir(*args, **kwargs):
    from sgb.common.utils.medallion import cleanup_temp_dir as cleanup

    return cleanup(*args, **kwargs)


def parse_retention_days(*args, **kwargs):
    from sgb.common.airflow.settings import parse_retention_days as parse

    return parse(*args, **kwargs)


NOW = datetime(2026, 11, 29, 12, 0)


def _bronze(root, dataset, day):
    folder = root / "bronze" / dataset / f"{day:%Y}" / f"{day:%m}" / f"{day:%d}"
    folder.mkdir(parents=True)
    (folder / f"{dataset}.parquet").write_bytes(b"x" * 100)
    return folder


def _silver(root, dataset, name, age_days):
    folder = root / "silver" / dataset
    folder.mkdir(parents=True, exist_ok=True)
    file = folder / name
    file.write_bytes(b"y" * 10)
    ts = (NOW - timedelta(days=age_days)).timestamp()
    os.utime(file, (ts, ts))
    return file


@pytest.fixture
def temp_dir(tmp_path):
    root = tmp_path / "geosgb"
    root.mkdir()
    return root


def test_bronze_keeps_retention_window_and_removes_older_days(temp_dir):
    today = _bronze(temp_dir, "aflora", NOW)
    limit = _bronze(temp_dir, "aflora", NOW - timedelta(days=7))   # exatamente no limite: fica
    old = _bronze(temp_dir, "aflora", NOW - timedelta(days=8))     # passou do limite: sai
    other_month = _bronze(temp_dir, "lito", datetime(2026, 9, 30))

    result = cleanup_temp_dir(temp_dir, 7, now=NOW)

    assert today.exists() and limit.exists()
    assert not old.exists() and not other_month.exists()
    assert sorted(result.bronze_dirs) == sorted([old.as_posix(), other_month.as_posix()])
    assert result.bytes_freed == 200
    # pastas que ficaram vazias saem (lito inteiro), as raízes ficam
    assert not (temp_dir / "bronze" / "lito").exists()
    assert (temp_dir / "bronze").is_dir()


def test_silver_removes_only_stale_files(temp_dir):
    fresh = _silver(temp_dir, "solo", "solo_amostras.parquet", age_days=1)
    stale = _silver(temp_dir, "antigo", "antigo.parquet", age_days=30)

    result = cleanup_temp_dir(temp_dir, 7, now=NOW)

    assert fresh.exists()
    assert not stale.exists()
    assert result.silver_files == [stale.as_posix()]


def test_silver_keeps_new_empty_dataset_dir(temp_dir):
    """Uma task acabou de criar silver/<dataset> (vazia) e ainda vai gravar: a limpeza não pode removê-la."""
    new_dir = temp_dir / "silver" / "em_execucao"
    new_dir.mkdir(parents=True)

    cleanup_temp_dir(temp_dir, 7, now=datetime.now())

    assert new_dir.is_dir()


def test_dry_run_deletes_nothing(temp_dir):
    old = _bronze(temp_dir, "aflora", NOW - timedelta(days=30))
    stale = _silver(temp_dir, "antigo", "antigo.parquet", age_days=30)

    result = cleanup_temp_dir(temp_dir, 7, dry_run=True, now=NOW)

    assert old.exists() and stale.exists()
    assert result.bronze_dirs == [old.as_posix()] and result.silver_files == [stale.as_posix()]
    assert result.bytes_freed == 110


def test_unknown_layout_and_other_dirs_are_not_touched(temp_dir):
    odd = temp_dir / "bronze" / "manual" / "x" / "y" / "z"
    odd.mkdir(parents=True)
    (odd / "f.txt").write_text("manter")
    outside = temp_dir / "outra_pasta" / "f.txt"
    outside.parent.mkdir()
    outside.write_text("manter")
    ts = (NOW - timedelta(days=365)).timestamp()
    os.utime(outside, (ts, ts))

    result = cleanup_temp_dir(temp_dir, 7, now=NOW)

    assert (odd / "f.txt").exists() and outside.exists()
    assert result.skipped == [odd.as_posix()]


def test_symlinks_are_not_followed(temp_dir, tmp_path):
    target = tmp_path / "fora"
    target.mkdir()
    (target / "importante.parquet").write_text("manter")
    day_parent = temp_dir / "bronze" / "link" / "2020" / "01"
    day_parent.mkdir(parents=True)
    (day_parent / "01").symlink_to(target, target_is_directory=True)

    cleanup_temp_dir(temp_dir, 7, now=NOW)

    assert (target / "importante.parquet").exists()


def test_missing_temp_dir_fails(tmp_path):
    with pytest.raises(FileNotFoundError):
        cleanup_temp_dir(tmp_path / "nao_existe", 7, now=NOW)


@pytest.mark.parametrize("value, expected", [("7", 7), (" 30 ", 30), (1, 1)])
def test_parse_retention_days(value, expected):
    assert parse_retention_days(value) == expected


@pytest.mark.parametrize("value", ["0", "-1", "abc", "", True, "1.5"])
def test_parse_retention_days_invalid(value):
    with pytest.raises(ValueError):
        parse_retention_days(value)
