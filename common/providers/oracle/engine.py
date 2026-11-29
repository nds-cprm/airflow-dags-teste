import logging
import threading

from airflow.models import Variable


log = logging.getLogger("airflow.task")

_client_lock = threading.Lock()
_client_initialized = False


def init_oracle_client_once() -> bool:
    """Liga o modo "thick" do oracledb (usa o Oracle Instant Client), uma única vez por processo.

    Controlado pela Variable GEOSGB_ORACLE_THICK_MODE (padrão "true"). Com "false", mantém o modo "thin".
    Retorna True se o modo thick está ativo.
    """
    global _client_initialized

    import oracledb

    if Variable.get("GEOSGB_ORACLE_THICK_MODE", default_var="true").lower() not in ("true", "1", "yes", "sim"):
        log.info("Oracle em modo thin (GEOSGB_ORACLE_THICK_MODE desligado)")
        return False

    with _client_lock:
        if not _client_initialized:
            oracledb.init_oracle_client()
            _client_initialized = True
            log.info("Oracle Instant Client inicializado (modo thick)")

    return True


class _CxOracleCompat:
    """Faz o oracledb passar por cx_Oracle para o dialeto "oracle" do SQLAlchemy 1.4.

    O SQLAlchemy 1.4 não tem o dialeto oracle+oracledb (só a partir da 2.0) e recusa cx_Oracle < 5.2, mas a versão
    do oracledb é 3.x. Por isso a versão é anunciada como 8.3.0 (valor aceito pelo dialeto) e todo o resto é repassado
    ao oracledb. O objeto é entregue direto ao create_engine(module=...), sem alterar sys.modules nem o próprio oracledb.

    TODO: remover ao migrar para o SQLAlchemy 2 (Airflow 3) e usar "oracle+oracledb://".
    """
    version = "8.3.0"

    def __getattr__(self, name):
        import oracledb

        return getattr(oracledb, name)


def get_oracle_engine(conn_id: str, **kwargs):
    """Cria um engine SQLAlchemy 1.4 para a Connection Oracle do Airflow, já com o oracledb inicializado."""
    from airflow.providers.oracle.hooks.oracle import OracleHook
    from sqlalchemy import create_engine

    init_oracle_client_once()

    # A URI do provider vem como oracle+oracledb://, que o SQLAlchemy 1.4 desconhece
    uri = OracleHook(oracle_conn_id=conn_id).get_uri().replace("+oracledb", "")

    return create_engine(uri, module=_CxOracleCompat(), **kwargs)
