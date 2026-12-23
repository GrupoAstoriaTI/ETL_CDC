from datetime import datetime, timedelta

# Unidade do epoch por tipo lógico do Debezium.
# Com time.precision.mode=connect, DATE e TIMESTAMP chegam como org.apache.kafka.connect.data.Timestamp (ms)
EPOCH_UNITS = {
    "org.apache.kafka.connect.data.Timestamp": "ms",
    "io.debezium.time.Timestamp": "ms",
    "io.debezium.time.MicroTimestamp": "us",
    "io.debezium.time.NanoTimestamp": "ns",
    "org.apache.kafka.connect.data.Date": "days",
    "io.debezium.time.Date": "days",
}
ZONED_TIMESTAMP = "io.debezium.time.ZonedTimestamp"
TEMPORAL_BQ_TYPES = {"DATETIME", "TIMESTAMP", "DATE"}

# Data base em UTC sem fuso: o Debezium envia DATE/TIMESTAMP do Oracle como "horário de parede" desde 1970-01-01
EPOCH = datetime(1970, 1, 1)

def extract_logical_types(envelope_schema):
    """Retorna {coluna: tipo lógico} a partir do 'schema' do envelope do Debezium."""
    logical_types = {}
    for section in (envelope_schema or {}).get("fields", []):
        if section.get("field") not in ("before", "after"):
            continue
        for field in section.get("fields", []):
            if field.get("name"):
                logical_types[field["field"]] = field["name"]
    return logical_types

def extract_field_names(envelope_schema):
    """Colunas presentes no 'after'/'before' do schema do Debezium (após o column.include.list)."""
    names = set()
    for section in (envelope_schema or {}).get("fields", []):
        if section.get("field") in ("before", "after"):
            names.update(field["field"] for field in section.get("fields", []))
    return names

def _from_epoch(value, unit):
    # timedelta em vez de utcfromtimestamp: aceita datas anteriores a 1970 também no Windows
    if unit == "days":
        return EPOCH + timedelta(days=value)
    if unit == "ms":
        return EPOCH + timedelta(milliseconds=value)
    if unit == "us":
        return EPOCH + timedelta(microseconds=value)
    # ns: truncado para µs, a resolução máxima do datetime
    return EPOCH + timedelta(microseconds=value // 1000)

def _format(dt, bq_type):
    if bq_type == "DATE":
        return dt.date().isoformat()
    if bq_type == "TIMESTAMP":
        return f"{dt.isoformat(sep=' ')}+00:00"
    return dt.isoformat(sep=" ")

def convert_temporal_values(data, bq_types, logical_types):
    """Converte in-place as colunas temporais (epoch ou ISO) para o texto aceito pelo BigQuery.
    logical_types vem do schema da mensagem e fica vazio se schemas.enable=false."""
    for col, bq_type in bq_types.items():
        if bq_type not in TEMPORAL_BQ_TYPES:
            continue
        value = data.get(col)
        if value is None:
            continue
        logical = logical_types.get(col)

        if isinstance(value, str):
            # TIMESTAMP WITH TIME ZONE chega como texto ISO-8601 (ex: 2024-05-01T10:00:00-03:00)
            if bq_type != "TIMESTAMP" and logical == ZONED_TIMESTAMP:
                dt = datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=None)
                data[col] = _format(dt, bq_type)
            continue

        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"Valor {value!r} da coluna {col} não pode ser convertido para {bq_type}")

        if logical and logical not in EPOCH_UNITS:
            raise ValueError(f"Tipo lógico '{logical}' da coluna {col} não é suportado para {bq_type}")
        # Sem schema na mensagem, assume milissegundos (padrão do time.precision.mode=connect)
        unit = EPOCH_UNITS.get(logical, "ms")
        data[col] = _format(_from_epoch(int(value), unit), bq_type)
    return data
