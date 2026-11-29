from airflow.providers.postgres.hooks.postgres import PostgresHook
from sgb.common.airflow.providers.sql.hooks import GeoPandasMixin


class GeoPandasMsSqlHook(PostgresHook, GeoPandasMixin):
    pass
