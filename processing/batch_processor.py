import json
from collections import Counter, defaultdict
from bigquery.client import BQRepository
from transform.type_mapper import get_bq_schema
from transform.value_converter import convert_temporal_values, extract_field_names, extract_logical_types
from utils.logger import get_logger

logger = get_logger(__name__)

class BatchProcessor:
    def __init__(self, bq_repo=None):
        # bq_repo permite trocar a forma de gravação (ex: BQAppendRepository no modo test_append)
        self.bq_repo = bq_repo or BQRepository()
        self._bq_types_cache = {}
        self._columns_checked = set()

    def _bq_types(self, table_name):
        # {coluna: tipo BQ} de cada tabela, calculado uma vez a partir do columns.json
        if table_name not in self._bq_types_cache:
            schema = get_bq_schema(table_name, self.bq_repo.columns_config)
            self._bq_types_cache[table_name] = {f.name: f.field_type for f in schema}
        return self._bq_types_cache[table_name]

    def _check_missing_columns(self, table_name, envelope_schema):
        # Coluna do columns.json ausente no evento vira NULL no BigQuery; em geral é nome divergente
        # do Oracle, que o column.include.list do Debezium descarta.
        if table_name in self._columns_checked or not envelope_schema:
            return
        self._columns_checked.add(table_name)
        received = extract_field_names(envelope_schema)
        missing = [col for col in self._bq_types(table_name) if col not in received]
        if missing:
            logger.warning(
                f"[{table_name}] Colunas do columns.json ausentes nos eventos do Debezium: {missing}. "
                f"Elas serão gravadas como NULL. Colunas recebidas: {sorted(received)}. "
                f"Confira os nomes no Oracle e rode 'python main.py connector' após corrigir."
            )
        else:
            logger.success(f"[{table_name}] Todas as colunas do columns.json estão presentes nos eventos do Debezium.")

    def process(self, messages):
        tables_data = defaultdict(dict)
        ops = Counter()
        discarded = 0

        for msg in messages:
            location = f"{msg.topic()}[{msg.partition()}]@{msg.offset()}"
            val = msg.value()
            if not val:
                # Tombstone gerado pelo Debezium após um delete
                logger.debug(f"Tombstone ignorado: {location}")
                continue

            try:
                envelope = json.loads(val.decode('utf-8'))
                payload = envelope.get('payload') or {}
            except (UnicodeDecodeError, ValueError) as e:
                logger.error(f"Mensagem com JSON inválido descartada ({location}): {e}")
                discarded += 1
                continue

            if not payload:
                logger.warning(f"Mensagem sem 'payload' descartada ({location}). Verifique o value.converter do Debezium.")
                discarded += 1
                continue

            # Mesmo formato de chave do columns.json: "<schema minúsculo>.<TABELA>"
            source_info = payload.get('source') or {}
            schema_name = (source_info.get('schema') or '').lower()
            table_raw = source_info.get('table') or ''
            table_name = f"{schema_name}.{table_raw}"

            op = payload.get('op')

            if not schema_name or not table_raw:
                logger.warning(f"Evento sem schema/tabela de origem descartado ({location}).")
                discarded += 1
                continue

            if op not in ('c', 'u', 'd', 'r'):
                logger.warning(f"Operação '{op}' não suportada ignorada: tabela={table_name} ({location})")
                discarded += 1
                continue

            if table_name not in self.bq_repo.columns_config:
                # Interrompe o lote para não confirmar offsets de eventos que não seriam gravados
                logger.error(f"Tabela '{table_name}' recebida do Kafka não está configurada em config/columns.json ({location}).")
                raise ValueError(f"Tabela não configurada em columns.json: {table_name}")

            # Em deletes só o 'before' traz os valores (inclusive a PK)
            data = payload.get('after') if op != 'd' else payload.get('before')
            if not data:
                logger.warning(f"Evento sem dados descartado: op={op}, tabela={table_name} ({location})")
                discarded += 1
                continue

            self._check_missing_columns(table_name, envelope.get('schema'))

            # DATE/TIMESTAMP chegam como epoch (ms/µs/ns/dias) e precisam virar texto ISO para o BigQuery
            try:
                convert_temporal_values(data, self._bq_types(table_name), extract_logical_types(envelope.get('schema')))
            except ValueError as e:
                logger.error(f"Falha ao converter colunas de data/hora: tabela={table_name} ({location}): {e}")
                raise

            pks = self.bq_repo.get_primary_keys(table_name)
            pk_tuple = tuple(data.get(k) for k in pks)
            if None in pk_tuple:
                logger.warning(f"Evento com chave primária nula: tabela={table_name}, pk={dict(zip(pks, pk_tuple))} ({location})")

            # Deduplicação por PK: o último evento do lote vence, e _cdc_op decide o MERGE
            data['_cdc_op'] = op
            tables_data[table_name][pk_tuple] = data
            ops[op] += 1

        logger.info(
            f"Lote analisado: {len(messages)} mensagens, operações={dict(ops)}, "
            f"descartadas={discarded}, tabelas={list(tables_data.keys())}"
        )
        if not tables_data:
            logger.warning("Nenhum registro válido no lote. Nada será enviado ao BigQuery.")

        for table_name, records_dict in tables_data.items():
            self.bq_repo.upsert_batch(table_name, list(records_dict.values()))
