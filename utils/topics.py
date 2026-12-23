import json
import re
from utils.config import settings

def table_to_topic(table: str) -> str:
    """Reproduz a regra de nomes de tópico do Debezium (maiúsculas, caracteres inválidos como '#' viram '_').
    Ex.: 'c##cdcuser.SERVICOS' -> 'oracle_etl.C__CDCUSER.SERVICOS'"""
    schema, name = table.split(".", 1)
    raw = f"{settings.KAFKA_TOPIC_PREFIX}.{schema.upper()}.{name.upper()}"
    return re.sub(r"[^a-zA-Z0-9._-]", "_", raw)

def get_cdc_topics():
    with open(settings.TABLES_CONFIG_PATH, encoding="utf-8") as f:
        tables = json.load(f)["tables"]
    return [table_to_topic(table) for table in tables]
