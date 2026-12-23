import sys
from debezium.connector_manager import ConnectorManager
from kafka.consumer import CDCConsumer
from utils.config import settings
from utils.logger import get_logger
from utils.topics import get_cdc_topics

logger = get_logger(__name__)

def load_topics():
    try:
        return get_cdc_topics()
    except (OSError, ValueError, KeyError) as e:
        logger.error(f"Não foi possível montar a lista de tópicos a partir de config/tables.json: {e}")
        sys.exit(1)

def main():
    if len(sys.argv) < 2:
        print("Uso: python main.py [connector|reset_connector [--yes] [--keep-history]|consumer|test_append]")
        sys.exit(1)

    command = sys.argv[1]

    if command == "connector":
        manager = ConnectorManager()
        if not manager.create_connector():
            sys.exit(1)
    elif command == "reset_connector":
        # Recria o conector sem offsets para forçar um novo snapshot das tabelas
        options = sys.argv[2:]
        if "--yes" not in options:
            print(
                "ATENÇÃO: o conector será removido e recriado sem offsets. Com DEBEZIUM_SNAPSHOT_MODE=initial,\n"
                "todas as tabelas do tables.json serão relidas (carga inicial) e reenviadas ao Kafka."
            )
            if input("Digite SIM para continuar: ").strip().upper() != "SIM":
                logger.warning("Reset do conector cancelado pelo usuário.")
                sys.exit(1)
        manager = ConnectorManager()
        if not manager.reset_connector(clear_history="--keep-history" not in options):
            sys.exit(1)
    elif command == "consumer":
        topics = load_topics()
        consumer = CDCConsumer()
        consumer.run(topics)
    elif command == "test_append":
        # Apenas para testes: grava sem MERGE (funciona no BigQuery Sandbox, sem billing)
        from bigquery.client_append import BQAppendRepository
        topics = load_topics()
        # Group id próprio: os offsets do teste não interferem no consumer de produção
        group_id = f"{settings.KAFKA_GROUP_ID}_test_append"
        logger.warning(
            f"MODO DE TESTE (append): eventos serão adicionados em <tabela>_changelog e consultáveis "
            f"pela view <tabela>_atual. group.id={group_id}"
        )
        consumer = CDCConsumer(bq_repo=BQAppendRepository(), group_id=group_id)
        consumer.run(topics)
    else:
        logger.error(f"Comando inválido: '{command}'. Use 'connector', 'reset_connector', 'consumer' ou 'test_append'.")
        sys.exit(1)

if __name__ == "__main__":
    main()
