import logging
import os
import shutil
import uuid

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional

from sgb.common.airflow.settings import get_temp_dir


log = logging.getLogger("airflow.task")


def ensure_file_exists(path) -> Path:
    """Garante que o arquivo (resultado de uma task anterior) existe. Dispara FileNotFoundError, com
    mensagem explícita, se o caminho não existir ou não for um arquivo. Retorna o próprio caminho."""
    file_path = Path(path)

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Arquivo não encontrado: {file_path.as_posix()}. "
            "Verifique se a task anterior concluiu e se GEOSGB_TEMP_DIR aponta para um diretório acessível a todos os workers."
        )

    return file_path


def get_run_date(context) -> date:
    """Data da execução da DAG, usada na partição do bronze: o fim do intervalo de dados (data_interval_end), no fuso
    do Airflow ([core] default_timezone).

    Num disparo manual, é o momento do disparo; numa execução agendada, o momento agendado (o ds/logical_date é o
    início do intervalo e, num agendamento mensal, cairia no mês anterior). Ao contrário do relógio, não muda quando
    a mesma execução é refeita (clear), então a reexecução grava na mesma pasta.

    `context` é o contexto da task (os **kwargs de uma task TaskFlow ou de um PythonOperator).
    """
    import pendulum
    from airflow.settings import TIMEZONE

    moment = context.get("data_interval_end") or context.get("logical_date")

    if moment is None:
        raise ValueError("Contexto da task sem data_interval_end nem logical_date: passe os **kwargs da task")

    return pendulum.instance(moment).in_timezone(TIMEZONE).date()


def get_bronze_out_dir(dataset_name: str, run_date: date, parents: bool = True, exist_ok: bool = True) -> Path:
    """bronze/<dataset>/AAAA/MM/DD sob GEOSGB_TEMP_DIR. `run_date` vem de get_run_date(context), não do relógio."""
    temp_dir = get_temp_dir() / "bronze" / dataset_name / f"{run_date:%Y}" / f"{run_date:%m}" / f"{run_date:%d}"

    if not temp_dir.exists():
        temp_dir.mkdir(parents=parents, exist_ok=exist_ok)

    return temp_dir


def get_silver_out_dir(dataset_name: str, parents: bool = True, exist_ok: bool = True) -> Path:
    temp_dir = get_temp_dir() / "silver" / dataset_name

    if not temp_dir.exists():
        temp_dir.mkdir(parents=parents, exist_ok=exist_ok)

    return temp_dir


@contextmanager
def atomic_output(path):
    """Grava um arquivo de forma atômica: entrega um caminho temporário na mesma pasta e, se o bloco terminar sem
    erro, troca o arquivo final por ele (os.replace). Se der erro, apaga o temporário e mantém o arquivo anterior.

    Quem lê o arquivo nunca vê uma gravação pela metade, e uma reexecução pode sobrescrever o resultado com segurança.

        with atomic_output(out_file) as tmp:
            df.to_parquet(tmp)
    """
    final = Path(path)
    tmp = final.with_name(f".{final.name}.{uuid.uuid4().hex}.tmp")

    try:
        yield tmp
        os.replace(tmp, final)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


# --- Limpeza de GEOSGB_TEMP_DIR (DAG maintenance/limpeza_temp.dag.py) ---

@dataclass
class CleanupResult:
    """Resumo de uma limpeza (ou do que seria apagado, com dry_run)."""
    bronze_dirs: list[str] = field(default_factory=list)
    silver_files: list[str] = field(default_factory=list)
    empty_dirs: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    bytes_freed: int = 0


def _size(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size

    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file() and not p.is_symlink())


def _bronze_day(day_dir: Path) -> Optional[date]:
    """Data de bronze/<dataset>/AAAA/MM/DD a partir do caminho; None se o caminho não seguir o layout."""
    try:
        return date(int(day_dir.parent.parent.name), int(day_dir.parent.name), int(day_dir.name))
    except ValueError:
        return None


def cleanup_temp_dir(temp_dir: Path, retention_days: int, dry_run: bool = False, now: Optional[datetime] = None) -> CleanupResult:
    """Apaga os arquivos intermediários mais antigos que `retention_days` dentro de temp_dir.

    - bronze/<dataset>/AAAA/MM/DD: apaga as pastas de dias anteriores a (hoje - retention_days), pela data do caminho.
      Pastas fora desse layout não são tocadas (vão para `skipped`).
    - silver/<dataset>/<arquivo>: o silver é sobrescrito a cada execução; apaga os arquivos não modificados há mais de
      retention_days (datasets que deixaram de rodar).
    - Em seguida, remove as pastas que ficaram vazias (nunca as raízes bronze/ e silver/).

    Só atua dentro de temp_dir/bronze e temp_dir/silver; não segue links simbólicos. Com dry_run=True, só calcula.
    """
    if retention_days < 1:
        raise ValueError(f"retention_days deve ser >= 1, recebido: {retention_days}")

    temp_dir = Path(temp_dir)

    if not temp_dir.is_dir():
        raise FileNotFoundError(f"GEOSGB_TEMP_DIR não existe ou não é um diretório: {temp_dir}")

    now = now or datetime.now()
    cutoff_day = now.date() - timedelta(days=retention_days)
    cutoff_ts = (now - timedelta(days=retention_days)).timestamp()
    result = CleanupResult()

    def remove(path: Path):
        result.bytes_freed += _size(path)

        if not dry_run:
            shutil.rmtree(path) if path.is_dir() else path.unlink()

    # bronze: pastas de dia antigas
    bronze = temp_dir / "bronze"

    for day_dir in sorted(bronze.glob("*/*/*/*")) if bronze.is_dir() else []:
        if day_dir.is_symlink() or not day_dir.is_dir():
            continue

        day = _bronze_day(day_dir)

        if day is None:
            result.skipped.append(day_dir.as_posix())
        elif day < cutoff_day:
            remove(day_dir)
            result.bronze_dirs.append(day_dir.as_posix())

    # silver: arquivos não modificados no período
    silver = temp_dir / "silver"

    for file in sorted(silver.rglob("*")) if silver.is_dir() else []:
        if file.is_file() and not file.is_symlink() and file.stat().st_mtime < cutoff_ts:
            remove(file)
            result.silver_files.append(file.as_posix())

    # Pastas vazias (de baixo para cima), sem remover bronze/ e silver/. Uma DAG pode estar rodando ao mesmo tempo:
    # - silver/<dataset> é criada vazia (get_silver_out_dir) antes da gravação; por isso só sai a pasta vazia que não
    #   foi modificada no período de retenção.
    # - no bronze, uma task pode criar a pasta do dia entre a checagem e a remoção: o rmdir falha e a pasta fica.
    if not dry_run:
        for root, only_old in ((bronze, False), (silver, True)):
            if not root.is_dir():
                continue

            folders = sorted((p for p in root.rglob("*") if p.is_dir() and not p.is_symlink()), key=lambda p: len(p.parts), reverse=True)

            for folder in folders:
                if any(folder.iterdir()) or (only_old and folder.stat().st_mtime >= cutoff_ts):
                    continue

                try:
                    folder.rmdir()
                    result.empty_dirs.append(folder.as_posix())
                except OSError:
                    log.info("Pasta deixou de estar vazia durante a limpeza (mantida): %s", folder)

    return result
