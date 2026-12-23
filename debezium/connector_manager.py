import json
import time
import requests
from utils.logger import get_logger
from utils.config import settings

logger = get_logger(__name__)

# Timeout (s) das chamadas ao Kafka Connect: parar um conector durante um snapshot grande pode passar de 15 s
REQUEST_TIMEOUT = 60

# Espera máxima (s) por mudanças de estado no reset (parada do conector, exclusão de tópico)
RESET_WAIT_TIMEOUT = 60

# Valores aceitos pelo conector Oracle do Debezium 3.x para snapshot.mode
VALID_SNAPSHOT_MODES = {
    "always", "initial", "initial_only", "no_data", "recovery",
    "when_needed", "configuration_based", "custom",
}

class ConnectorManager:
    def __init__(self):
        self.url = f"{settings.DEBEZIUM_CONNECT_URL}/connectors"
        self.connector_name = "debezium_oracle_cdc"

    def check_status(self):
        try:
            resp = requests.get(f"{self.url}/{self.connector_name}/status", timeout=REQUEST_TIMEOUT)
        except requests.exceptions.RequestException as e:
            logger.error(f"Falha de conexão com Kafka Connect ({settings.DEBEZIUM_CONNECT_URL}): {e}")
            return None

        if resp.status_code == 404:
            logger.info(f"Conector '{self.connector_name}' ainda não existe no Kafka Connect.")
            return None
        if resp.status_code != 200:
            logger.error(f"Kafka Connect retornou HTTP {resp.status_code} ao consultar o status do conector: {resp.text}")
            return None

        status = resp.json()
        state = status.get("connector", {}).get("state")
        if state == "RUNNING":
            logger.success(f"Conector '{self.connector_name}' encontrado. Estado: {state}")
        else:
            logger.warning(f"Conector '{self.connector_name}' encontrado, mas não está em execução. Estado: {state}")

        for task in status.get("tasks", []):
            task_state = task.get("state")
            if task_state == "FAILED":
                logger.error(f"Task {task.get('id')} do conector falhou: {task.get('trace', 'sem detalhes')}")
            elif task_state != "RUNNING":
                logger.warning(f"Task {task.get('id')} do conector em estado {task_state}.")
        return state

    def create_connector(self):
        missing = settings.missing(
            "DEBEZIUM_CONNECT_URL", "ORACLE_HOST", "ORACLE_DATABASE_NAME",
            "KAFKA_TOPIC_PREFIX", "KAFKA_HISTORY_TOPIC",
        )
        if missing:
            logger.error(f"Configurações obrigatórias ausentes no .env: {', '.join(missing)}")
            return False

        if settings.DEBEZIUM_SNAPSHOT_MODE not in VALID_SNAPSHOT_MODES:
            logger.error(
                f"DEBEZIUM_SNAPSHOT_MODE inválido: '{settings.DEBEZIUM_SNAPSHOT_MODE}'. "
                f"Valores aceitos: {', '.join(sorted(VALID_SNAPSHOT_MODES))}"
            )
            return False

        state = self.check_status()

        try:
            with open(settings.TABLES_CONFIG_PATH, encoding="utf-8") as f:
                tables = json.load(f)["tables"]

            with open(settings.COLUMNS_CONFIG_PATH, encoding="utf-8") as f:
                columns_config = json.load(f)
        except (OSError, ValueError, KeyError) as e:
            logger.error(f"Falha ao ler os arquivos de configuração (tables.json/columns.json): {e}")
            return False

        # Colunas fora do columns.json são descartadas pelo Debezium já na origem
        column_include_list = []
        for table, meta in columns_config.items():
            for col in meta["columns"].keys():
                column_include_list.append(f"{table}.{col}")

        config = {
            "name": self.connector_name,
            "config": {
                "connector.class": "io.debezium.connector.oracle.OracleConnector",
                "tasks.max": "1",
                "database.hostname": settings.ORACLE_HOST,
                "database.port": settings.ORACLE_PORT,
                "database.user": settings.ORACLE_USER,
                "database.password": settings.ORACLE_PASSWORD,
                "database.dbname": settings.ORACLE_DATABASE_NAME,
                "database.pdb.name": settings.ORACLE_SERVICE_NAME,
                "topic.prefix": settings.KAFKA_TOPIC_PREFIX,
                "schema.include.list": settings.ORACLE_MAIN_SCHEME,
                "table.include.list": ",".join(tables),
                "column.include.list": ",".join(column_include_list),
                "schema.history.internal.kafka.bootstrap.servers": settings.KAFKA_INTERNAL_BOOTSTRAP_SERVERS,
                "schema.history.internal.kafka.topic": settings.KAFKA_HISTORY_TOPIC,
                "snapshot.mode": settings.DEBEZIUM_SNAPSHOT_MODE,
                "snapshot.locking.mode": 'none',  # sem lock de tabela durante o snapshot
                "decimal.handling.mode": "double",
                "time.precision.mode": "connect"  # DATE/TIMESTAMP como epoch em ms (ver value_converter)
            }
        }

        try:
            config["config"].update(self.build_snapshot_overrides(columns_config))
        except ValueError as e:
            logger.error(f"Configuração de snapshot inválida no columns.json: {e}")
            return False

        if state is not None:
            # Conector já existe: aplica mudanças do .env/tables.json/columns.json sem recriá-lo
            return self.update_connector(config["config"])

        logger.info(
            f"Criando conector '{self.connector_name}' para {len(tables)} tabela(s): {tables} "
            f"(snapshot.mode={settings.DEBEZIUM_SNAPSHOT_MODE})"
        )
        try:
            resp = requests.post(self.url, json=config, timeout=REQUEST_TIMEOUT)
        except requests.exceptions.RequestException as e:
            logger.error(f"Falha de conexão com Kafka Connect ao criar o conector: {e}")
            return False

        if resp.status_code in (200, 201):
            logger.success("Conector Debezium criado com sucesso.")
            return True
        if resp.status_code == 409:
            logger.warning(
                f"Conector '{self.connector_name}' já existe (estado: {state}). "
                f"Para recriá-lo do zero, use: python main.py reset_connector. Resposta: {resp.text}"
            )
        else:
            logger.error(f"Falha ao criar conector (HTTP {resp.status_code}): {resp.text}")
        return False

    def _get_state(self):
        """Estado do conector sem gerar logs (None = não existe; 'ERRO' = Kafka Connect inacessível)."""
        try:
            resp = requests.get(f"{self.url}/{self.connector_name}/status", timeout=REQUEST_TIMEOUT)
        except requests.exceptions.RequestException:
            return "ERRO"
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            return "ERRO"
        return resp.json().get("connector", {}).get("state")

    def _wait_state(self, expected, timeout=RESET_WAIT_TIMEOUT):
        limit = time.monotonic() + timeout
        while time.monotonic() < limit:
            if self._get_state() == expected:
                return True
            time.sleep(1)
        return False

    def _stop_connector(self):
        # PUT /stop (Kafka Connect 3.5+): para as tasks e libera os offsets para alteração
        try:
            resp = requests.put(f"{self.url}/{self.connector_name}/stop", timeout=REQUEST_TIMEOUT)
        except requests.exceptions.RequestException as e:
            logger.error(f"Falha de conexão com Kafka Connect ao parar o conector: {e}")
            return False
        if resp.status_code not in (200, 202, 204):
            logger.error(
                f"Falha ao parar o conector (HTTP {resp.status_code}): {resp.text}. "
                f"A API de reset de offsets exige Kafka Connect 3.6 ou superior."
            )
            return False
        if not self._wait_state("STOPPED"):
            logger.error(f"Conector '{self.connector_name}' não chegou ao estado STOPPED em {RESET_WAIT_TIMEOUT} s.")
            return False
        logger.success(f"Conector '{self.connector_name}' parado (STOPPED).")
        return True

    def _delete_offsets(self):
        # DELETE /offsets (Kafka Connect 3.6+): apaga a posição salva no redo log (SCN).
        # Sem isso, um conector recriado com o mesmo nome retomaria do ponto antigo e não faria snapshot.
        try:
            resp = requests.delete(f"{self.url}/{self.connector_name}/offsets", timeout=REQUEST_TIMEOUT)
        except requests.exceptions.RequestException as e:
            logger.error(f"Falha de conexão com Kafka Connect ao apagar os offsets do conector: {e}")
            return False
        if resp.status_code not in (200, 202, 204):
            logger.error(f"Falha ao apagar os offsets do conector (HTTP {resp.status_code}): {resp.text}")
            return False
        logger.success(f"Offsets do conector '{self.connector_name}' apagados.")
        return True

    def _delete_connector(self):
        try:
            resp = requests.delete(f"{self.url}/{self.connector_name}", timeout=REQUEST_TIMEOUT)
        except requests.exceptions.RequestException as e:
            logger.error(f"Falha de conexão com Kafka Connect ao remover o conector: {e}")
            return False
        if resp.status_code not in (200, 202, 204, 404):
            logger.error(f"Falha ao remover o conector (HTTP {resp.status_code}): {resp.text}")
            return False
        if not self._wait_state(None):
            logger.error(f"Conector '{self.connector_name}' ainda aparece no Kafka Connect após {RESET_WAIT_TIMEOUT} s.")
            return False
        logger.success(f"Conector '{self.connector_name}' removido do Kafka Connect.")
        return True

    def _delete_history_topic(self):
        # Com offsets zerados o snapshot regrava o histórico; um histórico antigo pode conter DDLs
        # de tabelas/colunas que não existem mais e impedir o conector de subir.
        topic = settings.KAFKA_HISTORY_TOPIC
        if not settings.KAFKA_BOOTSTRAP_SERVERS:
            logger.warning("KAFKA_BOOTSTRAP_SERVERS não definido: o tópico de histórico de schema não foi apagado.")
            return True
        from confluent_kafka.admin import AdminClient
        from confluent_kafka import KafkaException

        admin = AdminClient({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS})
        try:
            if topic not in admin.list_topics(timeout=10).topics:
                logger.info(f"Tópico de histórico de schema '{topic}' não existe. Nada a apagar.")
                return True
            admin.delete_topics([topic], operation_timeout=30)[topic].result()
        except KafkaException as e:
            logger.error(f"Falha ao apagar o tópico de histórico de schema '{topic}' no Kafka: {e}")
            return False

        # A exclusão é assíncrona no broker: espera sumir antes de o Debezium recriá-lo
        limit = time.monotonic() + RESET_WAIT_TIMEOUT
        while time.monotonic() < limit:
            try:
                if topic not in admin.list_topics(timeout=10).topics:
                    logger.success(f"Tópico de histórico de schema '{topic}' apagado.")
                    return True
            except KafkaException:
                pass
            time.sleep(1)
        logger.error(f"Tópico '{topic}' ainda existe no Kafka após {RESET_WAIT_TIMEOUT} s.")
        return False

    def reset_connector(self, clear_history=True):
        """Recria o conector sem offsets (e, opcionalmente, sem histórico de schema) para refazer o snapshot.
        Tópicos de dados e offsets do consumer não mudam; deletes ocorridos com o conector fora não chegam ao BigQuery."""
        if settings.DEBEZIUM_SNAPSHOT_MODE in ("no_data", "recovery"):
            logger.warning(
                f"DEBEZIUM_SNAPSHOT_MODE={settings.DEBEZIUM_SNAPSHOT_MODE}: o conector será recriado sem carga de dados. "
                f"Use 'initial' no .env para refazer a carga inicial."
            )

        state = self._get_state()
        if state == "ERRO":
            logger.error(f"Kafka Connect inacessível ou com erro em {settings.DEBEZIUM_CONNECT_URL}. Reset cancelado.")
            return False

        if state is None:
            logger.info(f"Conector '{self.connector_name}' não existe no Kafka Connect: nada a parar ou remover.")
        else:
            logger.warning(f"Iniciando reset do conector '{self.connector_name}' (estado atual: {state}).")
            if not (self._stop_connector() and self._delete_offsets() and self._delete_connector()):
                logger.error("Reset interrompido. Verifique o estado do conector antes de tentar novamente.")
                return False

        if clear_history and not self._delete_history_topic():
            logger.error("Reset interrompido: o conector foi removido, mas não foi recriado.")
            return False

        if not self.create_connector():
            logger.error("Conector removido, mas a recriação falhou. Corrija o erro e rode: python main.py connector")
            return False
        logger.success(
            f"Reset concluído: conector '{self.connector_name}' recriado sem offsets "
            f"(snapshot.mode={settings.DEBEZIUM_SNAPSHOT_MODE})."
        )
        return True

    def build_snapshot_select(self, table, snapshot_conf):
        """Monta o SELECT do snapshot a partir do bloco "snapshot" do columns.json (where, order_by, limit)."""
        unknown = set(snapshot_conf) - {"where", "order_by", "limit"}
        if unknown:
            raise ValueError(f"{table}: chaves desconhecidas em 'snapshot': {sorted(unknown)}")

        schema, name = table.split(".", 1)
        query = f'SELECT * FROM "{schema.upper()}"."{name.upper()}"'
        if snapshot_conf.get("where"):
            query += f" WHERE {snapshot_conf['where']}"
        if snapshot_conf.get("order_by"):
            query += f" ORDER BY {snapshot_conf['order_by']}"

        limit = snapshot_conf.get("limit")
        if limit is not None:
            if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
                raise ValueError(f"{table}: 'limit' deve ser um inteiro positivo (recebido: {limit!r})")
            # ROWNUM (compatível com Oracle 11g+) em subconsulta para ser aplicado depois do ORDER BY
            query = f"SELECT * FROM ({query}) WHERE ROWNUM <= {limit}"
        return query

    def build_snapshot_overrides(self, columns_config):
        # snapshot.select.statement.overrides: consulta própria da carga inicial por tabela
        overrides = {}
        for table, meta in columns_config.items():
            snapshot_conf = meta.get("snapshot")
            if not snapshot_conf:
                continue
            schema, name = table.split(".", 1)
            key = f"{schema.upper()}.{name.upper()}"
            overrides[key] = self.build_snapshot_select(table, snapshot_conf)
            logger.info(f"Carga inicial de {key} filtrada: {overrides[key]}")

        if not overrides:
            return {}
        if settings.DEBEZIUM_SNAPSHOT_MODE in ("no_data", "recovery"):
            logger.warning(
                f"Há filtros de carga inicial no columns.json, mas DEBEZIUM_SNAPSHOT_MODE={settings.DEBEZIUM_SNAPSHOT_MODE} "
                f"não faz carga de dados. Use 'initial' para que os filtros tenham efeito."
            )
        config = {"snapshot.select.statement.overrides": ",".join(overrides)}
        for key, query in overrides.items():
            config[f"snapshot.select.statement.overrides.{key}"] = query
        return config

    def update_connector(self, new_config):
        config_url = f"{self.url}/{self.connector_name}/config"
        try:
            resp = requests.get(config_url, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
        except requests.exceptions.RequestException as e:
            logger.error(f"Falha ao consultar a configuração atual do conector: {e}")
            return False

        current = resp.json()
        changed = sorted(k for k in (set(new_config) | set(current)) - {"name"} if current.get(k) != new_config.get(k))
        if not changed:
            logger.info("Conector operando com a configuração atual. Nenhuma ação necessária.")
            return True

        for key in changed:
            if "password" in key:
                logger.warning(f"Configuração alterada: {key} = ***")
            else:
                logger.warning(f"Configuração alterada: {key}: {current.get(key)!r} -> {new_config.get(key)!r}")
        try:
            resp = requests.put(config_url, json=new_config, timeout=REQUEST_TIMEOUT)
        except requests.exceptions.RequestException as e:
            logger.error(f"Falha de conexão com Kafka Connect ao atualizar o conector: {e}")
            return False
        if resp.status_code in (200, 201):
            logger.success(
                f"Conector '{self.connector_name}' atualizado ({len(changed)} configuração(ões)). "
                f"As mudanças valem para os próximos eventos; snapshot.mode não é reaplicado "
                f"(para refazer a carga inicial: python main.py reset_connector)."
            )
            return True
        logger.error(f"Falha ao atualizar o conector (HTTP {resp.status_code}): {resp.text}")
        return False
