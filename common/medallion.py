from pathlib import Path
from airflow.models import Variable
from datetime import datetime


def get_temp_dir() -> Path:
    """Raiz dos arquivos temporários. Lida em tempo de execução (e não na importação do módulo),
    para não consultar o banco do Airflow a cada parse das DAGs."""
    return Path(Variable.get("GEOSGB_TEMP_DIR", "/tmp/geosgb"))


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


def get_bronze_out_dir(dataset_name: str, parents: bool = True, exist_ok: bool = True) -> Path:
    now = datetime.now()
    temp_dir = get_temp_dir() / "bronze" / dataset_name / now.strftime("%Y") / now.strftime("%m") / now.strftime("%d") 

    if not temp_dir.exists():
        temp_dir.mkdir(parents=parents, exist_ok=exist_ok)

    return temp_dir


def get_silver_out_dir(dataset_name: str, parents: bool = True, exist_ok: bool = True) -> Path:
    temp_dir = get_temp_dir() / "silver" / dataset_name

    if not temp_dir.exists():
        temp_dir.mkdir(parents=parents, exist_ok=exist_ok)

    return temp_dir
