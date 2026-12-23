import re
from google.cloud import bigquery
from utils.logger import get_logger

logger = get_logger(__name__)

ORACLE_TO_BQ = {
    "INTEGER": "INT64",
    "FLOAT": "FLOAT64",
    "BINARY_FLOAT": "FLOAT64",
    "BINARY_DOUBLE": "FLOAT64",
    "VARCHAR2": "STRING",
    "CHAR": "STRING",
    "NVARCHAR2": "STRING",
    "CLOB": "STRING",
    "DATE": "DATETIME",
    "BLOB": "BYTES",
    "RAW": "BYTES",
    "ROWID": "STRING"
}

# NUMBER, NUMBER(p), NUMBER(p,s), NUMBER(*,s)
_NUMBER_PATTERN = re.compile(r"^NUMBER\s*(?:\(\s*(\*|\d+)\s*(?:,\s*(-?\d+)\s*)?\))?$")

# TIMESTAMP, TIMESTAMP(n), TIMESTAMP(n) WITH [LOCAL] TIME ZONE
_TIMESTAMP_PATTERN = re.compile(r"^TIMESTAMP\s*(?:\(\s*\d+\s*\))?\s*(WITH\s+(?:LOCAL\s+)?TIME\s+ZONE)?$")

# Evita repetir o mesmo aviso a cada lote
_warned_types = set()

def oracle_to_bq_type(oracle_type):
    normalized = oracle_type.strip().upper()

    match = _NUMBER_PATTERN.match(normalized)
    if match:
        # Escala > 0 chega do Debezium como double (decimal.handling.mode=double).
        # NUMBER sem escala é tratado como inteiro; valores como 1.0 são convertidos na carga.
        scale = int(match.group(2) or 0)
        return "FLOAT64" if scale > 0 else "INT64"

    match = _TIMESTAMP_PATTERN.match(normalized)
    if match:
        # Sem fuso é "horário de parede" (DATETIME); com fuso é um instante absoluto (TIMESTAMP)
        return "TIMESTAMP" if match.group(1) else "DATETIME"

    if normalized in ORACLE_TO_BQ:
        return ORACLE_TO_BQ[normalized]

    # Tipos com tamanho, ex: VARCHAR2(100) -> VARCHAR2
    base_type = re.sub(r"\(.*?\)", "", normalized).strip()
    if base_type in ORACLE_TO_BQ:
        return ORACLE_TO_BQ[base_type]

    if normalized not in _warned_types:
        logger.warning(f"Tipo Oracle '{oracle_type}' sem mapeamento definido. Usando STRING no BigQuery.")
        _warned_types.add(normalized)
    return "STRING"

def get_bq_schema(table_name, columns_config):
    schema = []
    meta = columns_config.get(table_name, {})
    for col_name, oracle_type in meta.get("columns", {}).items():
        schema.append(bigquery.SchemaField(col_name, oracle_to_bq_type(oracle_type)))
    return schema
