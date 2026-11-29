from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from sgb.common.airflow.providers.sql.hooks import GeoPandasMixin


class GeoPandasMsSqlHook(MsSqlHook, GeoPandasMixin):
    pass