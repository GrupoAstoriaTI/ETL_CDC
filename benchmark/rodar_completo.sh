#!/usr/bin/env bash
# Benchmark completo: N repetições de todos os cenários (A_CDC, A_LEGADO, B, C, L) e consolidação.
# Uso (na raiz do projeto): BENCH_TABELAS="SCHEMA.TABELA" bash benchmark/rodar_completo.sh [rep_inicial] [rep_final]
# Ordem por repetição: A_CDC primeiro (deixa o consumer rodando), depois A_LEGADO/B/C/L, que dependem dele.
set -u
INI=${1:-1}; FIM=${2:-5}
export BENCH_TABELAS=${BENCH_TABELAS:?defina BENCH_TABELAS, ex.: BENCH_TABELAS=\"SCHEMA.TABELA\"}
PY=.venv-bench/Scripts/python; [ -x "$PY" ] || PY=.venv-bench/bin/python
mkdir -p benchmark/logs
log() { echo "$(date '+%F %T') | COMPLETO | $*"; }

# O A_CDC da próxima repetição exige o consumer parado (ele reseta conector, tópicos e grupo).
# O arquivo-sentinela encerra o laço supervisor; o kill derruba o processo em execução.
parar_consumer() {
  touch benchmark/resultados/parar_consumer
  if command -v powershell >/dev/null 2>&1; then
    powershell -NoProfile -c "Get-CimInstance Win32_Process | Where-Object { \$_.CommandLine -match 'main.py consumer' -and \$_.CommandLine -notmatch 'CimInstance' } | ForEach-Object { Stop-Process -Id \$_.ProcessId -Force -ErrorAction SilentlyContinue }"
  else
    pkill -f 'main.py consumer' || true
  fi
  sleep 15
  rm -f benchmark/resultados/parar_consumer
}

log "Tabelas: $BENCH_TABELAS | repetições $INI a $FIM"
for REP in $(seq "$INI" "$FIM"); do
  log "########## Repetição $REP ##########"
  bash benchmark/rodar_cenario_a_cdc.sh "$REP" > "benchmark/logs/cenario_A_CDC_$REP.log" 2>&1
  log "A_CDC rep $REP: $(tail -2 "benchmark/logs/cenario_A_CDC_$REP.log" | tr '\n' ' ')"
  bash benchmark/rodar_benchmark.sh "$REP" > "benchmark/logs/benchmark_rep$REP.log" 2>&1
  log "Cenários A_LEGADO/B/C/L rep $REP: $(tail -1 "benchmark/logs/benchmark_rep$REP.log")"
  parar_consumer
done
$PY -B benchmark/consolidar.py
log "Benchmark completo concluído."
