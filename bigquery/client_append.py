"""Apenas para testes (python main.py test_append): grava sem DML, compatível com o BigQuery Sandbox.
Eventos vão por append para "<tabela>_changelog"; a view "<tabela>_atual" expõe a última versão por PK."""
import os
import uuid
from datetime import datetime, timezone
from google.cloud import bigquery
from google.api_core.exceptions import Conflict, GoogleAPIError, NotFound
from google.auth.exceptions import DefaultCredentialsError
import json
from transform.type_mapper import get_bq_schema
from utils.logger import get_logger
from utils.config import settings

logger = get_logger(__name__)

# Colunas de controle adicionadas a cada evento gravado no changelog
CDC_METADATA_SCHEMA = [
    bigquery.SchemaField("_cdc_op", "STRING"),
    bigquery.SchemaField("_cdc_ingested_at", "TIMESTAMP"),
    bigquery.SchemaField("_cdc_batch_id", "STRING"),
]

class BQAppendRepository:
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
        self._checked_views = set()
        logger.success(f"Cliente BigQuery (modo APPEND de teste) inicializado: projeto={self.client.project}, dataset={self.dataset}")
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

    def _check_table_schema(self, table_id, table_name, existing_schema):
        # Avisa quando a tabela já existente no BQ foi criada com tipos diferentes do columns.json
        if table_id in self._checked_tables:
            return
        self._checked_tables.add(table_id)

        aliases = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL"}
        existing = {f.name: aliases.get(f.field_type, f.field_type) for f in existing_schema}
        for field in self._changelog_schema(table_name):
            current = existing.get(field.name)
            if current is None:
                logger.warning(f"Coluna '{field.name}' não existe na tabela {table_id}. Ela será adicionada no próximo append.")
            elif current != field.field_type:
                logger.warning(
                    f"Coluna '{field.name}' da tabela {table_id} é {current} no BigQuery, mas o esperado é "
                    f"{field.field_type}. O append pode falhar; ajuste a tabela ou o columns.json."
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

    def _changelog_schema(self, table_name):
        return get_bq_schema(table_name, self.columns_config) + CDC_METADATA_SCHEMA

    def get_primary_keys(self, table_name):
        return self.columns_config.get(table_name, {}).get("primary_key", ["ID"])

    def ensure_table(self, table_name):
        safe_table_name = table_name.replace('.', '_').replace('#', '')
        table_id = f"{self.client.project}.{self.dataset}.{safe_table_name}_changelog"
        try:
            table = self.client.get_table(table_id)
            self._check_table_schema(table_id, table_name, table.schema)
            return table_id
        except NotFound:
            logger.warning(f"Tabela {table_id} não existe no BigQuery. Criando...")
        except GoogleAPIError as e:
            logger.error(f"Falha ao consultar a tabela {table_id} no BigQuery: {e}")
            raise

        table = bigquery.Table(table_id, schema=self._changelog_schema(table_name))
        try:
            self.client.create_table(table)
        except GoogleAPIError as e:
            logger.error(f"Falha ao criar a tabela {table_id} no BigQuery: {e}")
            raise
        logger.success(f"Tabela criada no BigQuery: {table_id}")
        return table_id

    def ensure_view(self, table_name, table_id):
        # View com o estado atual: última versão de cada chave primária, sem os registros excluídos.
        # Os lotes são consumidos em sequência e cada lote tem no máximo um evento por chave,
        # então _cdc_ingested_at é suficiente para ordenar as versões.
        view_id = table_id.replace("_changelog", "_atual")
        if view_id in self._checked_views:
            return
        pks = ", ".join(self.get_primary_keys(table_name))
        view_query = f"""
        SELECT * EXCEPT (_cdc_op, _cdc_ingested_at, _cdc_batch_id, _cdc_rn)
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY {pks} ORDER BY _cdc_ingested_at DESC) AS _cdc_rn
            FROM `{table_id}`
        )
        WHERE _cdc_rn = 1 AND _cdc_op != 'd'
        """
        try:
            view = self.client.get_table(view_id)
            if view.view_query.strip() != view_query.strip():
                view.view_query = view_query
                self.client.update_table(view, ["view_query"])
                logger.success(f"View atualizada no BigQuery: {view_id}")
        except NotFound:
            logger.warning(f"View {view_id} não existe no BigQuery. Criando...")
            view = bigquery.Table(view_id)
            view.view_query = view_query
            try:
                self.client.create_table(view)
            except GoogleAPIError as e:
                logger.error(f"Falha ao criar a view {view_id} no BigQuery: {e}")
                raise
            logger.success(f"View criada no BigQuery: {view_id}")
        except GoogleAPIError as e:
            logger.error(f"Falha ao consultar/atualizar a view {view_id} no BigQuery: {e}")
            raise
        self._checked_views.add(view_id)

    def upsert_batch(self, table_name, records):
        if not records: return

        table_id = self.ensure_table(table_name)
        self.ensure_view(table_name, table_id)

        schema = self._changelog_schema(table_name)
        self._coerce_records(table_name, records, schema)

        # Mesmo instante e id para todo o lote: identifica a ordem de gravação na view
        ingested_at = datetime.now(timezone.utc).isoformat()
        batch_id = str(uuid.uuid4())
        for record in records:
            record["_cdc_ingested_at"] = ingested_at
            record["_cdc_batch_id"] = batch_id

        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition="WRITE_APPEND",
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            # Colunas novas no columns.json são adicionadas ao changelog durante a carga
            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
        )

        # Load direto na tabela de changelog (load jobs são permitidos no Sandbox)
        load_job = None
        try:
            load_job = self.client.load_table_from_json(records, table_id, job_config=job_config)
            load_job.result()
        except Exception as e:
            details = load_job.errors if load_job is not None and load_job.errors else None
            logger.error(
                f"[{table_name}] Falha no append de {len(records)} registros em {table_id}: {e}"
                + (f" | Detalhes: {details}" if details else "")
            )
            raise
        logger.success(
            f"[{table_name}] Batch de {load_job.output_rows} eventos adicionado em {table_id} "
            f"(lote {batch_id}, job {load_job.job_id})."
        )
