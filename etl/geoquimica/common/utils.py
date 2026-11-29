import io
import logging

from pathlib import Path

from sgb.common.utils.medallion import ensure_file_exists


log = logging.getLogger("airflow.task")


def export_parquet(df, out_dir, filename):
    """Grava o DataFrame em <out_dir>/<filename>. O diretório vem de
    sgb.common.utils.medallion (get_bronze_out_dir / get_silver_out_dir)."""
    out_file = Path(out_dir) / filename

    log.info("Exportando arquivo %s", out_file)

    df.to_parquet(out_file, index=True)
    # df.info() escreve no buffer (por padrão, stdout) e retorna None: captura o texto para o log
    buffer = io.StringIO()
    df.info(buf=buffer)
    log.info("Resumo do DataFrame:\n%s", buffer.getvalue())

    # Confirma que o arquivo foi realmente gravado antes de repassá-lo às próximas tasks
    ensure_file_exists(out_file)

    return out_file.as_posix()
