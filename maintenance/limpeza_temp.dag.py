"""Limpeza dos arquivos intermediários (bronze/silver) em GEOSGB_TEMP_DIR.

Roda todo dia e apaga o que for mais antigo que GEOSGB_TEMP_RETENTION_DAYS (ver cleanup_temp_dir em
sgb.common.utils.medallion). No disparo manual, os params permitem outra retenção e um modo só de simulação.
"""
from airflow.decorators import dag, task
from airflow.models.param import Param

from sgb.common.airflow.defaults import dag_defaults, default_args


@dag(
    dag_id="geosgb_limpeza_temp",
    schedule="@daily",
    description="Apaga os arquivos intermediários antigos de GEOSGB_TEMP_DIR",
    doc_md=__doc__,
    tags=["manutencao", "geosgb"],
    default_args=default_args,
    params={
        "retention_days": Param(
            default=None,
            type=["null", "integer"],
            minimum=1,
            title="Retenção (dias)",
            description="Mantém os arquivos dos últimos N dias. Vazio: usa a Variable GEOSGB_TEMP_RETENTION_DAYS (padrão 7).",
        ),
        "dry_run": Param(
            default=False,
            type="boolean",
            title="Só simular",
            description="Lista no log o que seria apagado, sem apagar nada.",
        ),
    },
    **dag_defaults,
)
def geosgb_limpeza_temp():

    @task
    def cleanup_temp_dir(**context):
        import pendulum
        from airflow.settings import TIMEZONE

        from sgb.common.airflow.settings import get_temp_dir, get_temp_retention_days, parse_retention_days
        from sgb.common.utils.medallion import cleanup_temp_dir as cleanup, log

        params = context["params"]
        retention_days = (
            get_temp_retention_days() if params.get("retention_days") is None
            else parse_retention_days(params["retention_days"], "param retention_days")
        )
        dry_run = bool(params.get("dry_run"))
        temp_dir = get_temp_dir()

        log.info("Limpando %s: retenção de %s dias%s", temp_dir, retention_days, " (simulação)" if dry_run else "")
        # "Agora" no fuso do Airflow, o mesmo das pastas do bronze (get_run_date)
        result = cleanup(temp_dir, retention_days, dry_run=dry_run, now=pendulum.now(TIMEZONE))

        verb = "Seriam apagados" if dry_run else "Apagados"
        log.info(
            "%s: %s pastas de dia do bronze, %s arquivos do silver, %.1f MB",
            verb, len(result.bronze_dirs), len(result.silver_files), result.bytes_freed / 1024 ** 2,
        )

        for path in result.bronze_dirs + result.silver_files:
            log.info("  %s", path)

        if result.skipped:
            log.warning("Pastas do bronze fora do layout AAAA/MM/DD (não tocadas): %s", result.skipped)

        return {
            "retention_days": retention_days,
            "dry_run": dry_run,
            "bronze_dirs": len(result.bronze_dirs),
            "silver_files": len(result.silver_files),
            "empty_dirs": len(result.empty_dirs),
            "bytes_freed": result.bytes_freed,
        }

    cleanup_temp_dir()


_dag = geosgb_limpeza_temp()


if __name__ == "__main__":
    _dag.test()
