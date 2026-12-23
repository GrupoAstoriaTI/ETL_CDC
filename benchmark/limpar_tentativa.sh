#!/usr/bin/env bash
# Encerra uma tentativa interrompida e descarta os resultados dela.
# Uso (na raiz do projeto): bash benchmark/limpar_tentativa.sh <CENARIO> <rep>
#   ex: bash benchmark/limpar_tentativa.sh A_CDC 1
set -u
CEN=$1; REP=$2
PY=.venv-bench/Scripts/python; [ -x "$PY" ] || PY=.venv-bench/bin/python
touch benchmark/resultados/parar_consumer benchmark/resultados/parar_coleta
sleep 8
# Processos restantes do benchmark (consumer, coletor, espera de carga)
if command -v powershell >/dev/null 2>&1; then
  powershell -NoProfile -c "Get-CimInstance Win32_Process | Where-Object { \$_.CommandLine -match 'main.py consumer|aguardar_carga|coleta_infra|rodar_cenario' -and \$_.CommandLine -notmatch 'CimInstance' } | ForEach-Object { Stop-Process -Id \$_.ProcessId -Force -ErrorAction SilentlyContinue }"
else
  pkill -f 'main.py consumer|aguardar_carga|coleta_infra|rodar_cenario' || true
fi
$PY -B - "$CEN" "$REP" <<'EOF'
import csv, pathlib, sys
cen, rep = sys.argv[1], sys.argv[2]
r = pathlib.Path("benchmark/resultados")
for f in r.glob("*.csv"):
    linhas = list(csv.reader(open(f, encoding="utf-8"), delimiter=";"))
    if not linhas or "cenario" not in linhas[0] or "rep" not in linhas[0]:
        continue
    i, j = linhas[0].index("cenario"), linhas[0].index("rep")
    novo = [l for l in linhas[1:] if not (l[i] == cen and l[j] == rep)]
    if len(novo) != len(linhas) - 1:
        with open(f, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh, delimiter=";"); w.writerow(linhas[0]); w.writerows(novo)
        print(f"{f.name}: {len(linhas) - 1 - len(novo)} linha(s) descartada(s)")
for f in r.glob(f"snapshots/*_{cen}_{rep}_*.json"):
    f.unlink()
EOF
mkdir -p benchmark/logs/descartados
for f in benchmark/logs/*_"$CEN"_"$REP".log; do [ -f "$f" ] && mv "$f" "benchmark/logs/descartados/$(date +%H%M%S)_$(basename "$f")"; done
rm -f benchmark/resultados/parar_consumer benchmark/resultados/parar_coleta
echo "Tentativa $CEN rep $REP descartada."
