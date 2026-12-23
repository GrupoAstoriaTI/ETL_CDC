import os
from pathlib import Path
from dotenv import load_dotenv

# Caminhos relativos à raiz do projeto, independentes do diretório de execução
BASE_DIR = Path(__file__).resolve().parent.parent

# Variáveis já definidas no ambiente
load_dotenv(BASE_DIR / ".env")

def _resolve_path(value):
    if not value:
        return value
    path = Path(value.replace("\\", "/"))
    return str(path if path.is_absolute() else BASE_DIR / path)

# A biblioteca do Google lê esta variável diretamente do ambiente, então ela é normalizada aqui
if os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = _resolve_path(os.environ["GOOGLE_APPLICATION_CREDENTIALS"])

class Settings:
    # Arquivos de configuração
    TABLES_CONFIG_PATH = BASE_DIR / "config" / "tables.json"
    COLUMNS_CONFIG_PATH = BASE_DIR / "config" / "columns.json"

    # Oracle
    ORACLE_HOST = os.getenv("ORACLE_HOST")
    ORACLE_PORT = os.getenv("ORACLE_PORT", "1521")
    ORACLE_SERVICE_NAME = os.getenv("ORACLE_SERVICE_NAME")
    ORACLE_USER = os.getenv("ORACLE_USER", "")
    ORACLE_PASSWORD = os.getenv("ORACLE_PASSWORD", "")
    ORACLE_DATABASE_NAME = os.getenv("ORACLE_DATABSE_NAME")
    ORACLE_MAIN_SCHEME = os.getenv("ORACLE_MAIN_SCHEME")

    # Kafka
    # Listener EXTERNAL (localhost:9092) fora do Docker; INTERNAL (kafka:29092) dentro do compose
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    # O Debezium roda na rede do Docker, então usa sempre o listener INTERNAL
    KAFKA_INTERNAL_BOOTSTRAP_SERVERS = os.getenv("KAFKA_INTERNAL_BOOTSTRAP_SERVERS", "kafka:29092")
    KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID")
    KAFKA_TOPIC_PREFIX = os.getenv("KAFKA_TOPIC_PREFIX")
    KAFKA_HISTORY_TOPIC = os.getenv("KAFKA_HISTORY_TOPIC")

    # Debezium
    DEBEZIUM_CONNECT_URL = os.getenv("DEBEZIUM_CONNECT_URL")
    DEBEZIUM_SNAPSHOT_MODE = os.getenv("DEBEZIUM_SNAPSHOT_MODE", "initial").strip().lower()

    # BigQuery
    GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "")
    BIGQUERY_DATASET = os.getenv("BIGQUERY_DATASET")
    # Região usada apenas se o dataset precisar ser criado (vazio = padrão do BigQuery, US)
    BIGQUERY_LOCATION = os.getenv("BIGQUERY_LOCATION")
    # Expiração das tabelas temporárias por lote: garante a limpeza se o processo cair antes do drop
    BIGQUERY_TEMP_EXPIRATION_MINUTES = int(os.getenv("BIGQUERY_TEMP_EXPIRATION_MINUTES", "60"))

    # Processamento em Lote
    BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
    BATCH_TIMEOUT_SECONDS = float(os.getenv("BATCH_TIMEOUT_SECONDS", "5.0"))

    def missing(self, *names):
        return [name for name in names if not getattr(self, name)]

settings = Settings()
