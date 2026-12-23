#!/usr/bin/env bash
# Cenário A do CDC (carga inicial via snapshot do Debezium) para as tabelas do benchmark.
# Uso (na raiz do projeto, com o consumer PARADO): bash benchmark/rodar_cenario_a_cdc.sh <rep>
#
# Passos: limpa as tabelas CDC no BigQuery -> marca início -> reset_connector (snapshot) ->
# consumer com reinício automático -> espera o destino ter todas as linhas -> marca fim.
# O consumer continua rodando ao final (para os cenários B/C/L); para pará-lo: crie benchmark/resultados/parar_consumer.
set -u
REP=${1:-1}
PY=.venv-bench/Scripts/python; [ -x "$PY" ] || PY=.venv-bench/bin/python
PYCDC=${PYCDC:-py -3.13}
export BENCH_TABELAS=${BENCH_TABELAS:?defina BENCH_TABELAS, ex.: BENCH_TABELAS=\"SCHEMA.TABELA\"}
TABELAS=$BENCH_TABELAS
# Lotes maiores no benchmark: menos MERGEs (cada MERGE lê a tabela de destino inteira no BigQuery)
export BATCH_SIZE=${BATCH_SIZE:-5000}
export PYTHONIOENCODING=utf-8
mkdir -p benchmark/logs benchmark/resultados
rm -f benchmark/resultados/parar_coleta benchmark/resultados/parar_consumer

echo "Removendo as tabelas CDC do BigQuery (destino vazio para medir a carga inicial)..."
$PY -B - <<'EOF'
import os, sys; sys.path.insert(0, "benchmark")
from common import bq_client, bq_table_id, logger
c = bq_client()
# Mesma regra do BQRepository: <schema minúsculo>_<TABELA>, sem "#"
for nome in (f"{s.lower()}_{t}".replace("#", "") for s, t in (x.upper().split(".", 1) for x in os.environ["BENCH_TABELAS"].split())):
    c.delete_table(bq_table_id(c, nome), not_found_ok=True)
    logger.success(f"Tabela {nome} removida do BigQuery (se existia).")
EOF

# Kafka limpo: sem os tópicos de dados das tabelas do benchmark e sem os offsets do grupo do consumer.
# Assim o consumer lê só os eventos do novo snapshot (nada de mensagens de repetições anteriores).
GRUPO=$(grep -E '^KAFKA_GROUP_ID=' .env | cut -d= -f2 | tr -d '\r' | sed 's/[[:space:]]*#.*//')
PREFIXO=$(grep -E '^KAFKA_TOPIC_PREFIX=' .env | cut -d= -f2 | tr -d '\r' | sed 's/[[:space:]]*#.*//')
curl -s -m 60 -X PUT "localhost:8083/connectors/debezium_oracle_cdc/pause" >/dev/null || true
docker exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 --delete --group "$GRUPO" 2>&1 | tail -1
for t in $TABELAS; do
  docker exec kafka kafka-topics --bootstrap-server kafka:29092 --delete --if-exists --topic "$PREFIXO.$t" && echo "Tópico $PREFIXO.$t removido"
done
TOPICOS=$(for t in $TABELAS; do echo "$PREFIXO.$t"; done)
for i in $(seq 1 30); do
  docker exec kafka kafka-topics --bootstrap-server kafka:29092 --list | grep -qxF "$TOPICOS" || break
  sleep 2
done

$PY -B benchmark/coleta_infra.py --cenario A_CDC --rep "$REP" > "benchmark/logs/infra_A_CDC_$REP.log" 2>&1 &
for t in $TABELAS; do $PY -B benchmark/cenario.py inicio --tabela "$t" --cenario A_CDC --rep "$REP" --obs "snapshot debezium, BATCH_SIZE=$BATCH_SIZE"; done

$PYCDC main.py reset_connector --yes || { echo "reset_connector falhou"; touch benchmark/resultados/parar_coleta; exit 1; }

# O consumer só sobe depois que o Debezium recriar os tópicos: assinando tópicos inexistentes, ele só os
# descobriria no próximo refresh de metadados (até 5 min), o que distorceria o tempo medido.
for i in $(seq 1 120); do
  faltam=0
  for t in $TABELAS; do docker exec kafka kafka-topics --bootstrap-server kafka:29092 --list | grep -qx "$PREFIXO.$t" || faltam=1; done
  [ $faltam = 0 ] && break
  sleep 3
done
echo "Tópicos das tabelas do benchmark disponíveis no Kafka."

# Consumer com reinício automático: o consumer encerra (exit 1) quando falha a gravação ou o commit do offset;
# o lote não confirmado é reprocessado ao reiniciar (at-least-once + MERGE idempotente).
(
  n=0
  while [ ! -f benchmark/resultados/parar_consumer ]; do
    n=$((n+1))
    echo "$(date '+%F %T') | INFO    | supervisor | Iniciando consumer (execução $n)"
    $PYCDC main.py consumer
    echo "$(date '+%F %T') | WARNING | supervisor | Consumer encerrou com código $? (execução $n)"
    sleep 5
  done
) >> "benchmark/logs/consumer_A_CDC_$REP.log" 2>&1 &
echo "Consumer (com reinício automático) iniciado. Log: benchmark/logs/consumer_A_CDC_$REP.log"

for t in $TABELAS; do
  $PY -B benchmark/aguardar_carga.py --tabela "$t" --cenario A_CDC --rep "$REP" --timeout-min 240 --intervalo-s 15
done
for t in $TABELAS; do $PY -B benchmark/cenario.py fim --tabela "$t" --cenario A_CDC --rep "$REP"; done
touch benchmark/resultados/parar_coleta
echo "Reinícios do consumer: $(grep -c 'Consumer encerrou' "benchmark/logs/consumer_A_CDC_$REP.log")"
echo "Cenário A_CDC rep $REP concluído."
