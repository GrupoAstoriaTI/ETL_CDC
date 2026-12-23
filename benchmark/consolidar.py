"""
Consolida os CSVs de resultados/ (média, desvio-padrão, mínimo e máximo por tabela, cenário e abordagem)
em resultados/consolidado.csv. Uso: python benchmark/consolidar.py
"""
import statistics
from collections import defaultdict

import csv

from common import RESULTADOS_DIR, ler_csv, logger


def numero(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def agrupar(linhas, chaves, metricas, fonte):
    grupos = defaultdict(lambda: defaultdict(list))
    for l in linhas:
        grupo = tuple(l.get(k, "") for k in ["tabela"] + chaves)
        for m in metricas:
            v = numero(l.get(m))
            if v is not None:
                grupos[grupo][m].append(v)
    saida = []
    for grupo, valores in sorted(grupos.items()):
        for m, vals in valores.items():
            saida.append({"tabela": grupo[0], "fonte": fonte, "cenario": grupo[1], "abordagem": grupo[2],
                          "detalhe": " ".join(grupo[3:]), "metrica": m, "n": len(vals),
                          "media": round(statistics.mean(vals), 4),
                          "desvio": round(statistics.stdev(vals), 4) if len(vals) > 1 else 0,
                          "min": round(min(vals), 4), "max": round(max(vals), 4)})
    return saida


def main():
    saida = []
    saida += agrupar(ler_csv("execucoes"), ["cenario", "abordagem"], ["duracao_s", "cpu_s", "pico_rss_mb"], "execucoes")
    saida += agrupar(ler_csv("latencia"), ["cenario", "abordagem", "operacao"], ["latencia_s"], "latencia")
    saida += agrupar(ler_csv("bigquery"), ["cenario", "abordagem"],
                     ["jobs", "mb_processados", "mb_faturados", "slot_ms"], "bigquery")
    saida += agrupar(ler_csv("infra"), ["cenario", "papel", "componente"],
                     ["cpu_pct_medio", "cpu_pct_pico", "mem_mb_media", "mem_mb_pico"], "infra")
    saida += agrupar(ler_csv("fidelidade"), ["cenario", "abordagem"],
                     ["faltando", "sobrando", "divergentes", "duplicadas_destino"], "fidelidade")
    oracle = [l for l in ler_csv("oracle") if l["delta"] != ""]
    for l in oracle:
        l["valor"] = l["delta"]
    saida += agrupar(oracle, ["cenario", "abordagem", "fonte", "metrica"], ["valor"], "oracle")

    if not saida:
        logger.warning("Nenhum resultado encontrado em benchmark/resultados/.")
        return
    destino = RESULTADOS_DIR / "consolidado.csv"
    with open(destino, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(saida[0].keys()), delimiter=";")
        writer.writeheader()
        writer.writerows(saida)
    logger.success(f"{len(saida)} linhas consolidadas em {destino}")
    for l in saida:
        if l["fonte"] in ("execucoes", "latencia", "bigquery"):
            logger.info(f"{l['tabela']:<22} {l['fonte']:<10} cen={l['cenario']:<3} {l['abordagem']:<7} {l['detalhe']:<8} "
                        f"{l['metrica']:<15} média={l['media']} dp={l['desvio']} (n={l['n']})")


if __name__ == "__main__":
    main()
