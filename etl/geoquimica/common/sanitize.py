# Data cleaning constants
SPACES_REGEX = r"\s+"
# Segunda lista é o padrão para missings de read_csv do pandas
MISSING_VALUES = ["", "N.A.", "<Null>"] + [" ", "#N/A", "#N/A N/A", "#NA", "-1.#IND", "-1.#QNAN", "-NaN", "-nan", "1.#IND", "1.#QNAN", "<NA>", "N/A", "NA", "NULL", "NaN", "None", "n/a", "nan", "null"]
NORMALIZE_VALUES = {
    ',': "."
}


# Funções para Pipes
def handle_missing(series, extra_missing_values=(), missing_values=MISSING_VALUES, spaces_regex=SPACES_REGEX):
    """Remove espaços e troca valores ausentes por None.

    missing_values substitui a lista padrão (MISSING_VALUES) quando o dataset tem regras próprias;
    extra_missing_values é acrescentado à lista em uso.
    """
    return (
        series.str.replace(spaces_regex, "", regex=True)
            .replace(list(missing_values) + list(extra_missing_values), None)
    )


def handle_normalized(series, extra_replaces=None):
    """Aplica as substituições de NORMALIZE_VALUES e, depois, as de extra_replaces (sem alterar nenhum dos dois)."""
    replaces = {**NORMALIZE_VALUES, **(extra_replaces or {})}

    for key, value in replaces.items():
        series = series.str.replace(key, value)

    return series
