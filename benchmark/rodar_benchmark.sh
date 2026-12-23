#!/usr/bin/env bash
# Executa uma repetição dos cenários A (legado), B, C e L para as tabelas do benchmark.
# O cenário A do CDC tem script próprio (rodar_cenario_a_cdc.sh), pois exige reset do conector.
#
# Pré-requisito: consumer CDC rodando (rodar_cenario_a_cdc.sh o deixa rodando com reinício automático).
# Uso (na raiz do projeto): bash benchmark/rodar_benchmark.sh <rep> [cenarios]
#   ex: bash benchmark/rodar_benchmark.sh 1            # A_LEGADO B C L
#       bash benchmark/rodar_benchmark.sh 2 "B L"
# Variáveis opcionais: C_MIN (duração do cenário C, padrão 30), INTERVALO_MIN (agendamento do legado, padrão 5)
set -u
REP=${1:?informe a repetição}
CENARIOS=${2:-"A_LEGADO B C L"}
C_MIN=${C_MIN:-30}
INTERVALO_MIN=${INTERVALO_MIN:-5}
PY=.venv-bench/Scripts/python; [ -x "$PY" ] || PY=.venv-bench/bin/python
export BENCH_TABELAS=${BENCH_TABELAS:?defina BENCH_TABELAS, ex.: BENCH_TABELAS=\"SCHEMA.TABELA\"}
TABELAS=$BENCH_TABELAS
SCHEMA=${TABELAS%%.*}  # schema da primeira tabela (filtro de tópicos e rótulo da coleta)
GRUPO=$(grep -E '^KAFKA_GROUP_ID=' .env | cut -d= -f2 | tr -d '\r' | sed 's/[[:space:]]*#.*//')
export PYTHONIOENCODING=utf-8
mkdir -p benchmark/logs benchmark/resultados
log() { echo "$(date '+%F %T') | BENCH   | $*"; }

marcar() {  # marcar inicio|fim <cenario> [obs]
  for t in $TABELAS; do $PY -B benchmark/cenario.py "$1" --tabela "$t" --cenario "$2" --rep "$REP" --obs "${3:-}"; done
}

coleta_inicio() {
  rm -f benchmark/resultados/parar_coleta
  $PY -B benchmark/coleta_infra.py --tabela "$SCHEMA.TODAS" --cenario "$1" --rep "$REP" > "benchmark/logs/infra_$1_$REP.log" 2>&1 &
  COLETA_PID=$!
  sleep 3
}

coleta_fim() {
  touch benchmark/resultados/parar_coleta
  wait "$COLETA_PID" 2>/dev/null
  rm -f benchmark/resultados/parar_coleta
}

esperar_cdc() {  # espera o consumer CDC confirmar todos os eventos (lag 0) das tabelas do benchmark
  sleep 20  # tempo para o LogMiner/Debezium publicar as mudanças recentes
  for i in $(seq 1 200); do
    lag=$(docker exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group "$GRUPO" 2>/dev/null \
          | awk -v s=".$SCHEMA." 'index($2, s) && $6 ~ /^[0-9]+$/ {n += $6} END {print n + 0}')
    [ "$lag" = 0 ] && { log "CDC em dia (lag 0)."; return 0; }
    sleep 3
  done
  log "AVISO: CDC ainda com lag $lag após a espera."
}

consumer_ativo() {
  docker exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group "$GRUPO" 2>/dev/null | grep -qF ".$SCHEMA."
}

if ! consumer_ativo; then
  log "ERRO: consumer CDC não está ativo no grupo $GRUPO. Rode antes: bash benchmark/rodar_cenario_a_cdc.sh"
  exit 1
fi

for CEN in $CENARIOS; do
  log "===== Cenário $CEN, repetição $REP ====="
  case $CEN in
  A_LEGADO)
    # Carga inicial do legado: destino removido antes, como na primeira execução de um job novo
    $PY -B - <<'EOF'
import os, sys; sys.path.insert(0, "benchmark")
from common import bq_client, bq_table_id, logger
c = bq_client()
for nome in (f"LEGADO_{x.upper().split('.', 1)[1]}" for x in os.environ["BENCH_TABELAS"].split()):
    c.delete_table(bq_table_id(c, nome), not_found_ok=True)
    logger.success(f"Tabela {nome} removida do BigQuery (se existia).")
EOF
    coleta_inicio A_LEGADO
    marcar inicio A_LEGADO "carga inicial do legado"
    for t in $TABELAS; do $PY -B benchmark/legado.py --tabela "$t" --cenario A_LEGADO --rep "$REP"; done
    marcar fim A_LEGADO
    coleta_fim
    for t in $TABELAS; do $PY -B benchmark/fidelidade.py --tabela "$t" --cenario A_LEGADO --rep "$REP" --abordagens legado,cdc; done
    ;;
  B)
    # 100 UPDATE + 50 INSERT + 20 DELETE por tabela; o CDC processa continuamente e o legado roda uma vez
    coleta_inicio B
    marcar inicio B "100 upd / 50 ins / 20 del por tabela"
    for t in $TABELAS; do $PY -B benchmark/carga_dml.py --tabela "$t" --cenario B --rep "$REP" --updates 100 --inserts 50 --deletes 20 --semente "$((REP * 1000))"; done
    for t in $TABELAS; do $PY -B benchmark/legado.py --tabela "$t" --cenario B --rep "$REP"; done
    esperar_cdc
    marcar fim B
    coleta_fim
    for t in $TABELAS; do $PY -B benchmark/fidelidade.py --tabela "$t" --cenario B --rep "$REP"; done
    ;;
  C)
    # Repouso: nenhuma alteração; legado agendado a cada INTERVALO_MIN e CDC escutando
    coleta_inicio C
    marcar inicio C "repouso ${C_MIN} min, legado a cada ${INTERVALO_MIN} min"
    pids=""
    for t in $TABELAS; do
      $PY -B benchmark/legado.py --tabela "$t" --cenario C --rep "$REP" --intervalo-min "$INTERVALO_MIN" --duracao-min "$C_MIN" \
        > "benchmark/logs/legado_C_${t#*.}_$REP.log" 2>&1 &
      pids="$pids $!"
    done
    wait $pids
    marcar fim C
    coleta_fim
    ;;
  L)
    # Latência: sondas insert/update/delete por tabela, com o legado agendado em paralelo
    DUR=$(( INTERVALO_MIN * 7 ))
    coleta_inicio L
    marcar inicio L "sondas de latência, legado a cada ${INTERVALO_MIN} min"
    pids=""
    for t in $TABELAS; do
      $PY -B benchmark/legado.py --tabela "$t" --cenario L --rep "$REP" --intervalo-min "$INTERVALO_MIN" --duracao-min "$DUR" \
        > "benchmark/logs/legado_L_${t#*.}_$REP.log" 2>&1 &
      pids="$pids $!"
    done
    sleep 60  # garante uma carga do legado já concluída antes da primeira sonda
    for op in insert update delete; do
      for t in $TABELAS; do
        $PY -B benchmark/latencia.py --tabela "$t" --cenario L --rep "$REP" --operacao "$op" --timeout-min $(( INTERVALO_MIN * 2 + 3 ))
      done
    done
    log "Sondas concluídas; aguardando o fim do agendamento do legado."
    wait $pids
    marcar fim L
    coleta_fim
    ;;
  *) log "Cenário desconhecido: $CEN" ;;
  esac
done
$PY -B benchmark/consolidar.py > /dev/null 2>&1
log "Repetição $REP concluída: $CENARIOS"
