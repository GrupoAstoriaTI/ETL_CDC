import signal
import sys
from confluent_kafka import Consumer, KafkaException, KafkaError
from processing.batch_processor import BatchProcessor
from utils.logger import get_logger
from utils.config import settings

logger = get_logger(__name__)
# Logs internos do cliente Kafka (librdkafka) redirecionados para o mesmo formato do projeto
kafka_client_logger = get_logger("librdkafka")

class CDCConsumer:
    def __init__(self, bq_repo=None, group_id=None):
        missing = settings.missing("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_GROUP_ID")
        if missing:
            logger.error(f"Configurações obrigatórias ausentes no .env: {', '.join(missing)}")
            sys.exit(1)
        self.group_id = group_id or settings.KAFKA_GROUP_ID

        conf = {
            'bootstrap.servers': settings.KAFKA_BOOTSTRAP_SERVERS,
            'group.id': self.group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # commit manual após a gravação no BigQuery (at-least-once)
            'error_cb': self._on_kafka_error,
            'logger': kafka_client_logger
        }
        self.consumer = Consumer(conf)
        self.processor = BatchProcessor(bq_repo)
        self.batch_size = int(settings.BATCH_SIZE)
        self.timeout = float(settings.BATCH_TIMEOUT_SECONDS)
        self._running = True

        # Encerramento limpo no Linux/Docker (docker stop / systemctl stop enviam SIGTERM)
        signal.signal(signal.SIGTERM, self._stop)
        logger.info(
            f"Consumidor configurado: bootstrap={settings.KAFKA_BOOTSTRAP_SERVERS}, "
            f"group.id={self.group_id}, batch_size={self.batch_size}, timeout={self.timeout}s"
        )

    def _stop(self, signum, frame):
        logger.warning(f"Sinal {signal.Signals(signum).name} recebido. Encerrando o consumidor...")
        self._running = False

    def _on_kafka_error(self, err):
        # Erros de conexão (ex: broker inacessível, hostname não resolvido) chegam aqui sem interromper o poll
        logger.error(
            f"Erro de comunicação com o Kafka: {err}. Verifique KAFKA_BOOTSTRAP_SERVERS "
            f"({settings.KAFKA_BOOTSTRAP_SERVERS}) e os KAFKA_ADVERTISED_LISTENERS do broker."
        )

    def _on_assign(self, consumer, partitions):
        assigned = [f"{p.topic}[{p.partition}]" for p in partitions]
        logger.success(f"Partições atribuídas ao consumidor: {assigned}")

    def _on_revoke(self, consumer, partitions):
        revoked = [f"{p.topic}[{p.partition}]" for p in partitions]
        logger.warning(f"Partições revogadas do consumidor: {revoked}")

    def _check_topics(self, topics):
        try:
            metadata = self.consumer.list_topics(timeout=10)
        except KafkaException as e:
            logger.error(f"Não foi possível listar os tópicos do Kafka ({settings.KAFKA_BOOTSTRAP_SERVERS}): {e}")
            return

        existing = set(metadata.topics)
        for topic in topics:
            if topic in existing:
                logger.success(f"Tópico encontrado no Kafka: {topic}")
            else:
                candidates = sorted(t for t in existing if t.startswith(f"{settings.KAFKA_TOPIC_PREFIX}."))
                logger.warning(
                    f"Tópico '{topic}' não existe no Kafka (o Debezium o cria no primeiro evento). "
                    f"Tópicos existentes com o prefixo '{settings.KAFKA_TOPIC_PREFIX}': {candidates or 'nenhum'}"
                )

    def run(self, topics):
        self._check_topics(topics)
        self.consumer.subscribe(topics, on_assign=self._on_assign, on_revoke=self._on_revoke)
        logger.info(f"Consumidor iniciado e escutando: {topics}")

        batch = []
        try:
            while self._running:
                msg = self.consumer.poll(timeout=self.timeout)

                if msg is None:
                    if batch: self._process_and_commit(batch)
                    batch = []
                    continue

                if msg.error():
                    code = msg.error().code()
                    if code == KafkaError._PARTITION_EOF:
                        continue
                    if code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        logger.warning(f"Tópico/partição inexistente no Kafka: {msg.error().str()}")
                        continue
                    logger.error(f"Erro fatal de rede no Kafka: {msg.error()}")
                    raise KafkaException(msg.error())

                batch.append(msg)

                if len(batch) >= self.batch_size:
                    self._process_and_commit(batch)
                    batch = []

        except KeyboardInterrupt:
            logger.warning("Processo interrompido via console.")
        finally:
            if batch: self._process_and_commit(batch)
            self.consumer.close()
            logger.info("Consumidor encerrado e desconectado do Kafka.")

    def _process_and_commit(self, batch):
        logger.info(f"Processando lote de {len(batch)} eventos...")
        try:
            self.processor.process(batch)
        except Exception as e:
            logger.error(
                f"Falha de gravação no BQ. Lote bloqueado para reprocessamento (offsets não confirmados). Erro: {e}",
                exc_info=True
            )
            # Sai sem confirmar o offset: o lote é relido no próximo start
            sys.exit(1)

        # Commit só depois do MERGE; reprocessar um lote já gravado é seguro (MERGE idempotente)
        try:
            self.consumer.commit(asynchronous=False)
        except KafkaException as e:
            logger.error(
                f"Lote gravado no BQ, mas falhou a confirmação do offset no Kafka. "
                f"Os eventos serão reprocessados (o MERGE é idempotente). Erro: {e}"
            )
            sys.exit(1)
        logger.success(f"Offset confirmado para {len(batch)} eventos.")
