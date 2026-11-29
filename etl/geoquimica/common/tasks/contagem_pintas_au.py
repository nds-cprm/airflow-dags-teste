import logging

from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from slugify import slugify

from sgb.common.utils.medallion import ensure_file_exists, get_bronze_out_dir, get_silver_out_dir
from sgb.etl.geoquimica.common.utils import export_parquet
from sgb.etl.geoquimica.common.models import GeoquimicaETLConfig
from sgb.etl.geoquimica.common.sanitize import handle_missing


log = logging.getLogger("airflow.task")


# Aqui 0 e "ND" também são tratados como ausentes
MISSING_VALUES_PINTAS = [
    "ND", "", "N.A.", 0, "0", " ", "#N/A", "#N/A N/A", "#NA", "-1.#IND", 
    "-1.#QNAN", "-NaN", "-nan", "1.#IND", "1.#QNAN", "<NA>", "N/A", "NA", 
    "NULL", "NaN", "None", "n/a", "nan", "null"
]


@task()
def sanitize_assay_dataset(dataset, assay_cols, etl: GeoquimicaETLConfig, **kwargs):
    import pandas as pd

    # Data cleaning constants
    humanized_columns = {
        "ouro_0_5_mm": "ouro (<0,5mm)",
        "ouro_0_5_1_mm": "ouro (0,5 a 1mm)",
        "ouro_1_mm": "ouro (>1mm)"
    }

    # Ler dados bronze
    df = pd.read_parquet(ensure_file_exists(dataset))        

    # Tratamento de dados de amostras
    valueColumn = etl.destination.assayTable.valueColumn

    if isinstance(valueColumn, tuple):
        valueColumn = "_".join(valueColumn)

    assay_df = (
        df.filter(assay_cols)
            .apply(lambda col: col.replace("", None))
            .rename(columns=lambda col: slugify(col, separator="_"))
            # Traz o objectid para o index do dataframe
            # .set_index(assay_meta, append=True)
            # Humaniza os nomes
            .rename(columns=humanized_columns)
            # De-pivot
            .stack()
            # Ajusta nomes
            .rename_axis(etl.destination.assayTable.indexColumns)
            .rename(valueColumn)
            # handle missing data on values
            .pipe(handle_missing, missing_values=MISSING_VALUES_PINTAS)
            .dropna()
    )

    # Index tem que ser único
    if not assay_df.index.is_unique:
        raise AirflowFailException(f"Index precisa ser único; duplicados (até 10): {assay_df.index[assay_df.index.duplicated()].unique().tolist()[:10]}")

    # Valores precisam atender a padrão de valores
    values_match = assay_df.astype(str).str.match(r"^\d+$")

    # try:
    if not values_match.all():
        raise AirflowFailException(f"Alguns valores <{assay_df[~values_match].shape[0]}> não coincidiram com a expressão regular: \n{assay_df[~values_match].head()}")
        
    # except AssertionError as e:
    #     log.warning(e)
    #     assay_error_oids = assay_df[~values_match].index.get_level_values(0).drop_duplicates().tolist()

    #     # Write errors
    #     out_assay_error_file = create_filename(src_schema, src_table_name, "csv", table_item, suffix="assay_errors")
    #     df[df.index.isin(assay_error_oids)].to_csv(out_assay_error_file, index=True)
    #     logging.warn(f"Amostras com problemas de validação de valores estão salvas no arquivo '{out_assay_error_file}'")
    
    # Gravar em Parquet
    return export_parquet(
        assay_df.to_frame(), 
        get_silver_out_dir(etl.name), 
        f"{etl.destination.schema}_{etl.destination.assayTable.name}.parquet"
    )
