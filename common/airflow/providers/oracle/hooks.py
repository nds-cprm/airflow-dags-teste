from airflow.providers.oracle.hooks.oracle import OracleHook
from sgb.common.airflow.providers.sql.hooks import GeoPandasMixin


class GeoPandasOracleHook(GeoPandasMixin, OracleHook):
    pass
