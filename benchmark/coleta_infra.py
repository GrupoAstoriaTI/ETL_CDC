"""
Amostra CPU, memória, rede e disco dos containers (docker stats) e dos processos Python dos ETLs durante um
cenário. Gera resultados/infra_amostras.csv (série temporal) e resultados/infra.csv (média e pico).

Uso: python benchmark/coleta_infra.py --cenario B --rep 1 --intervalo 2
  (encerra com Ctrl+C, --duracao-min ou criando benchmark/resultados/parar_coleta)
"""
import argparse
import json
import re
import statistics
import subprocess
import time

import psutil

from common import RESULTADOS_DIR, agora, append_csv, iso, logger

PAPEL_CONTAINER = {
    "debezium-connect": "cdc", "kafka": "cdc", "zookeeper": "cdc", "cdc-python-consumer": "cdc",
    "oracle-db": "origem", "kafdrop": "monitoramento",
}
UNIDADES = {"b": 1, "kb": 1e3, "mb": 1e6, "gb": 1e9, "tb": 1e12,
            "kib": 1024, "mib": 1024**2, "gib": 1024**3, "tib": 1024**4}


def para_bytes(texto):
    m = re.match(r"([\d.]+)\s*([a-zA-Z]+)", texto.strip())
    if not m:
        return 0.0
    return float(m.group(1)) * UNIDADES.get(m.group(2).lower(), 1)


def par(texto):
    a, _, b = texto.partition("/")
    return para_bytes(a), para_bytes(b)


def amostra_docker():
    try:
        saida = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                               capture_output=True, text=True, timeout=30, check=True).stdout
    except (subprocess.SubprocessError, FileNotFoundError) as e:
        logger.error(f"Falha ao executar 'docker stats': {e}")
        return []
    linhas = []
    for linha in saida.splitlines():
        d = json.loads(linha)
        mem, _ = par(d["MemUsage"])
        rx, tx = par(d["NetIO"])
        lido, escrito = par(d["BlockIO"])
        linhas.append({"componente": d["Name"], "tipo": "container", "papel": PAPEL_CONTAINER.get(d["Name"], "outros"),
                       "cpu_pct": float(d["CPUPerc"].rstrip("%") or 0), "mem_mb": round(mem / 1e6, 1),
                       "rede_rx_mb": round(rx / 1e6, 3), "rede_tx_mb": round(tx / 1e6, 3),
                       "disco_leitura_mb": round(lido / 1e6, 3), "disco_escrita_mb": round(escrito / 1e6, 3)})
    return linhas


class Processos:
    """Localiza os processos Python dos ETLs pelo comando e mede CPU/RAM com psutil."""

    def __init__(self):
        self.cache = {}

    def _papel(self, proc):
        try:
            cmd = " ".join(proc.cmdline())
        except (psutil.Error, OSError):
            return None
        if "legado.py" in cmd:
            return "legado"
        if "main.py" in cmd and ("consumer" in cmd or "test_append" in cmd):
            return "cdc"
        return None

    def amostra(self):
        linhas = []
        for proc in psutil.process_iter(["pid", "name"]):
            if "python" not in (proc.info["name"] or "").lower():
                continue
            papel = self._papel(proc)
            if not papel:
                continue
            try:
                # No Windows, o python.exe de um venv é só um lançador que abre o interpretador real como
                # processo filho com o mesmo comando: mede-se apenas o filho
                if any(self._papel(filho) == papel for filho in proc.children()):
                    continue
            except psutil.Error:
                continue
            if proc.pid not in self.cache:
                self.cache[proc.pid] = proc
                proc.cpu_percent(None)  # a primeira leitura só define a referência (retorna 0)
                continue
            try:
                p = self.cache[proc.pid]
                io = p.io_counters() if hasattr(p, "io_counters") else None
                linhas.append({"componente": f"{papel}-python-{proc.pid}", "tipo": "processo", "papel": papel,
                               "cpu_pct": p.cpu_percent(None), "mem_mb": round(p.memory_info().rss / 1e6, 1),
                               "rede_rx_mb": "", "rede_tx_mb": "",
                               "disco_leitura_mb": round(io.read_bytes / 1e6, 3) if io else "",
                               "disco_escrita_mb": round(io.write_bytes / 1e6, 3) if io else ""})
            except psutil.Error:
                self.cache.pop(proc.pid, None)
        return linhas


def main():
    p = argparse.ArgumentParser(description="Coleta CPU/RAM/rede/disco dos containers e dos ETLs durante um cenário.")
    p.add_argument("--cenario", required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--intervalo", type=float, default=2.0, help="Segundos entre amostras")
    p.add_argument("--duracao-min", type=float, default=0, help="Encerra sozinho após N minutos (0 = até Ctrl+C)")
    args = p.parse_args()

    processos = Processos()
    processos.amostra()
    serie = {}
    limite = time.monotonic() + args.duracao_min * 60 if args.duracao_min else None
    logger.info(f"Coleta de infraestrutura iniciada (cenário {args.cenario}, rep {args.rep}). Ctrl+C para encerrar.")
    try:
        parar = RESULTADOS_DIR / "parar_coleta"
        parar.unlink(missing_ok=True)
        while (limite is None or time.monotonic() < limite) and not parar.exists():
            t = time.monotonic()
            ts = iso(agora())
            amostras = amostra_docker() + processos.amostra()
            for a in amostras:
                a.update({"cenario": args.cenario, "rep": args.rep, "ts_utc": ts})
                serie.setdefault((a["componente"], a["papel"]), []).append(a)
            append_csv("infra_amostras", [{k: a[k] for k in ("cenario", "rep", "ts_utc", "componente", "tipo", "papel",
                                                               "cpu_pct", "mem_mb", "rede_rx_mb", "rede_tx_mb",
                                                               "disco_leitura_mb", "disco_escrita_mb")} for a in amostras])
            time.sleep(max(0.0, args.intervalo - (time.monotonic() - t)))
    except KeyboardInterrupt:
        logger.warning("Coleta encerrada via console.")

    resumo = []
    for (componente, papel), amostras in sorted(serie.items()):
        cpu = [a["cpu_pct"] for a in amostras]
        mem = [a["mem_mb"] for a in amostras]
        def delta(campo):
            vals = [a[campo] for a in amostras if a[campo] != ""]
            return round(vals[-1] - vals[0], 3) if len(vals) > 1 else ""
        resumo.append({"cenario": args.cenario, "rep": args.rep, "componente": componente, "papel": papel,
                       "amostras": len(amostras), "cpu_pct_medio": round(statistics.mean(cpu), 2),
                       "cpu_pct_pico": round(max(cpu), 2), "mem_mb_media": round(statistics.mean(mem), 1),
                       "mem_mb_pico": round(max(mem), 1), "rede_rx_mb": delta("rede_rx_mb"),
                       "rede_tx_mb": delta("rede_tx_mb"), "disco_leitura_mb": delta("disco_leitura_mb"),
                       "disco_escrita_mb": delta("disco_escrita_mb")})
    append_csv("infra", resumo)
    for r in resumo:
        logger.info(f"{r['componente']:<28} [{r['papel']}] CPU média {r['cpu_pct_medio']}% (pico {r['cpu_pct_pico']}%), "
                    f"RAM média {r['mem_mb_media']} MB (pico {r['mem_mb_pico']} MB)")


if __name__ == "__main__":
    main()
