import os
import uuid
from datetime import datetime, timedelta, timezone
from google.cloud import bigquery
from google.api_core.exceptions import Conflict, GoogleAPIError, NotFound
from google.auth.exceptions import DefaultCredentialsError
import json
from transform.type_mapper import get_bq_schema
from utils.logger import get_logger
from utils.config import settings

logger = get_logger(__name__)

class BQRepository:
    def __init__(self):
        try:
            self.client = bigquery.Client(project=settings.GCP_PROJECT_ID)
        except DefaultCredentialsError as e:
            logger.error(
                f"Credenciais do GCP não encontradas ou inválidas "
                f"(GOOGLE_APPLICATION_CREDENTIALS={os.getenv('GOOGLE_APPLICATION_CREDENTIALS')}): {e}"
            )
            raise
        self.dataset = settings.BIGQUERY_DATASET
        with open(settings.COLUMNS_CONFIG_PATH, encoding="utf-8") as f:
            self.columns_config = json.load(f)
        self._checked_tables = set()
        logger.success(f"Cliente BigQuery inicializado: projeto={self.client.project}, dataset={self.dataset}")
        self._check_dataset()

    def _check_dataset(self):
        dataset_id = f"{self.client.project}.{self.dataset}"
        try:
            self.client.get_dataset(dataset_id)
            logger.success(f"Dataset encontrado no BigQuery: {dataset_id}")
            return
        except NotFound:
            logger.warning(f"Dataset '{dataset_id}' não existe no BigQuery. Criando...")
        except GoogleAPIError as e:
            logger.warning(f"Não foi possível validar o dataset '{dataset_id}': {e}")
            return

        dataset = bigquery.Dataset(dataset_id)
        if settings.BIGQUERY_LOCATION:
            dataset.location = settings.BIGQUERY_LOCATION
        try:
            self.client.create_dataset(dataset)
        except Conflict:
            # Criado por outro processo entre a consulta e a criação
            logger.warning(f"Dataset '{dataset_id}' já existe no BigQuery. Seguindo com o dataset existente.")
            return
        except GoogleAPIError as e:
            logger.error(f"Falha ao criar o dataset '{dataset_id}' no BigQuery: {e}")
            raise
        logger.success(f"Dataset criado no BigQuery: {dataset_id} (região: {dataset.location or 'padrão'})")

    def _check_table_schema(self, table_id, table_name, table):
        # Adiciona colunas novas do columns.json e avisa sobre tipos divergentes na tabela já existente
        if table_id in self._checked_tables:
            return
        self._checked_tables.add(table_id)

        aliases = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL"}
        existing = {f.name: aliases.get(f.field_type, f.field_type) for f in table.schema}
        expected = get_bq_schema(table_name, self.columns_config)

        new_fields = [field for field in expected if field.name not in existing]
        if new_fields:
            # Adicionar colunas é uma alteração permitida pelo BigQuery e não afeta os dados existentes
            table.schema = list(table.schema) + new_fields
            try:
                self.client.update_table(table, ["schema"])
            except GoogleAPIError as e:
                logger.error(f"Falha ao adicionar as colunas {[f.name for f in new_fields]} na tabela {table_id}: {e}")
                self._checked_tables.discard(table_id)
                raise
            logger.success(f"Colunas adicionadas na tabela {table_id}: {[(f.name, f.field_type) for f in new_fields]}")

        expected_names = {field.name for field in expected}
        unused = [name for name in existing if name not in expected_names]
        if unused:
            logger.warning(
                f"Colunas da tabela {table_id} que não estão no columns.json e não serão mais preenchidas: {unused}. "
                f"Remova-as manualmente se não forem necessárias."
            )

        for field in expected:
            current = existing.get(field.name)
            if current is not None and current != field.field_type:
                logger.warning(
                    f"Coluna '{field.name}' da tabela {table_id} é {current} no BigQuery, mas o columns.json "
                    f"indica {field.field_type}. O MERGE pode falhar; ajuste a tabela ou o columns.json."
                )

    def _coerce_records(self, table_name, records, schema):
        # Debezium envia NUMBER sem precisão como double (1.0); colunas INT64 precisam de inteiros
        int_columns = [f.name for f in schema if f.field_type in ("INT64", "INTEGER")]
        for record in records:
            for col in int_columns:
                value = record.get(col)
                if isinstance(value, float):
                    if not value.is_integer():
                        logger.error(
                            f"[{table_name}] Valor decimal {value} na coluna INT64 '{col}'. "
                            f"Declare a coluna com escala no columns.json, ex: NUMBER(15,2)."
                        )
                        raise ValueError(f"Valor {value} incompatível com INT64 na coluna {col}")
                    record[col] = int(value)

    def get_primary_keys(self, table_name):
        return self.columns_config.get(table_name, {}).get("primary_key", ["ID"])

    def ensure_table(self, table_name):
        safe_table_name = table_name.replace('.', '_').replace('#', '')
        table_id = f"{self.client.project}.{self.dataset}.{safe_table_name}"
        try:
            table = self.client.get_table(table_id)
            self._check_table_schema(table_id, table_name, table)
            return table_id
        except NotFound:
            logger.warning(f"Tabela {table_id} não existe no BigQuery. Criando...")
        except GoogleAPIError as e:
            logger.error(f"Falha ao consultar a tabela {table_id} no BigQuery: {e}")
            raise

        schema = get_bq_schema(table_name, self.columns_config)
        table = bigquery.Table(table_id, schema=schema)
        try:
            self.client.create_table(table)
        except GoogleAPIError as e:
            logger.error(f"Falha ao criar a tabela {table_id} no BigQuery: {e}")
            raise
        logger.success(f"Tabela criada no BigQuery: {table_id}")
        return table_id

    def create_temp_table(self, table_id, schema):
        # Nome único por lote: instâncias/lotes simultâneos nunca sobrescrevem a temporária um do outro.
        # A expiração remove a tabela automaticamente se o processo cair antes do drop_temp_table.
        temp_table_id = f"{table_id}_temp_{uuid.uuid4().hex}"
        temp_table = bigquery.Table(temp_table_id, schema=schema)
        temp_table.expires = datetime.now(timezone.utc) + timedelta(minutes=settings.BIGQUERY_TEMP_EXPIRATION_MINUTES)
        try:
            self.client.create_table(temp_table)
        except GoogleAPIError as e:
            logger.error(f"Falha ao criar a tabela temporária {temp_table_id}: {e}")
            raise
        logger.success(f"Tabela temporária criada: {temp_table_id} (expira em {settings.BIGQUERY_TEMP_EXPIRATION_MINUTES} min)")
        return temp_table_id

    def drop_temp_table(self, temp_table_id):
        try:
            self.client.delete_table(temp_table_id, not_found_ok=True)
        except GoogleAPIError as e:
            # Não falha o lote: a expiração definida na criação remove a tabela depois
            logger.warning(f"Não foi possível remover a tabela temporária {temp_table_id} (ela expirará sozinha): {e}")
            return
        logger.success(f"Tabela temporária removida: {temp_table_id}")

    def upsert_batch(self, table_name, records):
        if not records: return

        table_id = self.ensure_table(table_name)

        schema = get_bq_schema(table_name, self.columns_config)
        schema.append(bigquery.SchemaField("_cdc_op", "STRING"))
        self._coerce_records(table_name, records, schema)

        temp_table_id = self.create_temp_table(table_id, schema)
        try:
            self._load_and_merge(table_name, records, schema, table_id, temp_table_id)
        finally:
            # Removida também em caso de falha: uma nova tentativa sempre cria outra temporária
            self.drop_temp_table(temp_table_id)

    def _load_and_merge(self, table_name, records, schema, table_id, temp_table_id):
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition="WRITE_TRUNCATE",
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )

        load_job = None
        try:
            load_job = self.client.load_table_from_json(records, temp_table_id, job_config=job_config)
            load_job.result()
        except Exception as e:
            details = load_job.errors if load_job is not None and load_job.errors else None
            logger.error(
                f"[{table_name}] Falha ao carregar {len(records)} registros na tabela temporária {temp_table_id}: {e}"
                + (f" | Detalhes: {details}" if details else "")
            )
            raise
        logger.success(f"[{table_name}] {load_job.output_rows} registros carregados em {temp_table_id} (job {load_job.job_id}).")

        # MERGE idempotente: reaplicar o mesmo lote leva ao mesmo estado final
        pks = self.get_primary_keys(table_name)
        pk_condition = " AND ".join([f"T.{pk} = S.{pk}" for pk in pks])

        cols = [field.name for field in schema if field.name != "_cdc_op"]
        update_set = ", ".join([f"{col} = S.{col}" for col in cols])
        insert_cols = ", ".join(cols)
        insert_vals = ", ".join([f"S.{col}" for col in cols])

        merge_query = f"""
        MERGE `{table_id}` T
        USING `{temp_table_id}` S ON {pk_condition}
        WHEN MATCHED AND S._cdc_op = 'd' THEN DELETE
        WHEN MATCHED AND S._cdc_op != 'd' THEN UPDATE SET {update_set}
        WHEN NOT MATCHED BY TARGET AND S._cdc_op != 'd' THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
        try:
            query_job = self.client.query(merge_query)
            query_job.result()
        except Exception as e:
            logger.error(f"[{table_name}] Falha no MERGE em {table_id}: {e}")
            logger.debug(f"[{table_name}] Query executada:\n{merge_query}")
            raise
        logger.success(
            f"[{table_name}] Batch de {len(records)} registros integrado em {table_id} "
            f"({query_job.num_dml_affected_rows} linhas afetadas, job {query_job.job_id})."
        )
