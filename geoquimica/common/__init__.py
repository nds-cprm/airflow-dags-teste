import logging

from airflow.utils.dates import days_ago
from pathlib import Path
from pendulum import duration

from sgb.common.medallion import ensure_file_exists


log = logging.getLogger("airflow.task")


default_args = {
    'owner': 'digeop',
    'depends_on_past': False,
    'start_date': days_ago(2),
    'email': ['carlos.mota@sgb.gov.br'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': duration(minutes=10),
}

def export_parquet(df, out_dir, filename):
    """Grava o DataFrame em <out_dir>/<filename>. O diretório vem de
    sgb.common.medallion (get_bronze_out_dir / get_silver_out_dir)."""
    out_file = Path(out_dir) / filename

    log.info("Exportando arquivo %s", out_file)

    df.to_parquet(out_file, index=True)
    log.info(df.info())

    # Confirma que o arquivo foi realmente gravado antes de repassá-lo às próximas tasks
    ensure_file_exists(out_file)

    return out_file.as_posix()