"""
Compara a origem (Oracle) com os destinos do legado e do CDC no BigQuery: chaves faltando, sobrando
(DELETE não propagado) e duplicadas, valores divergentes por coluna e contagem de NULLs.

Uso (com os pipelines em dia): python benchmark/fidelidade.py --tabela SCHEMA.TABELA --cenario B --rep 1
"""
import argparse
import random
import re
from datetime import date, datetime

from google.cloud import bigquery

from common import (TAG, Bench, append_csv, bq_client, bq_query, bq_table_id, colunas_tabela, conectar_leitura,
                    ler_json, logger, nome_resultado, salvar_json)

NUMERICO = re.compile(r"^-?\d+(\.\d+)?([eE][-+]?\d+)?$")
LOTE_CHAVES = 1000


def normalizar(v):
    """Datas no segundo, números com 6 casas, texto numérico vira número (o legado grava NUMBER sem escala
    como STRING) e espaços à direita são ignorados. NULL fica None, então NULL x 0 conta como divergência."""
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.replace(microsecond=0, tzinfo=None).isoformat()
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day).isoformat()
    if isinstance(v, str):
        v = v.rstrip()
        if NUMERICO.match(v):
            v = float(v)
        else:
            return v
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return round(float(v), 6)
    return str(v)


def chaves_oracle(cur, pk):
    cur.execute(f"SELECT /* {TAG} */ {', '.join(pk)} FROM {Bench.TABELA_ORACLE}")
    return {tuple(normalizar(v) for v in l) for l in cur}


def chaves_bq(client, table_id, pk):
    linhas = bq_query(client, f"SELECT {', '.join(pk)} FROM `{table_id}`")
    chaves = [tuple(normalizar(l[c]) for c in pk) for l in linhas]
    return set(chaves), len(chaves) - len(set(chaves))


def linhas_oracle(cur, colunas, pk, chaves=None):
    sql = f"SELECT /* {TAG} */ {', '.join(colunas)} FROM {Bench.TABELA_ORACLE}"
    dados = {}

    def ler():
        for linha in cur:
            reg = {c: normalizar(v) for c, v in zip(colunas, linha)}
            dados[tuple(reg[k] for k in pk)] = reg

    if chaves is None:
        cur.execute(sql)
        ler()
    else:
        for i in range(0, len(chaves), LOTE_CHAVES):
            lote = chaves[i:i + LOTE_CHAVES]
            binds = ", ".join(f":{j + 1}" for j in range(len(lote)))
            cur.execute(f"{sql} WHERE {pk[0]} IN ({binds})", [k[0] for k in lote])
            ler()
    return dados


def linhas_bq(client, table_id, colunas, pk, chaves=None):
    sql = f"SELECT {', '.join(colunas)} FROM `{table_id}`"
    if chaves is None:
        linhas = bq_query(client, sql)
    else:
        param = bigquery.ArrayQueryParameter("chaves", "INT64", [int(k[0]) for k in chaves])
        linhas = bq_query(client, f"{sql} WHERE {pk[0]} IN UNNEST(@chaves)", [param])
    return {tuple(normalizar(l[k]) for k in pk): {c: normalizar(l[c]) for c in colunas} for l in linhas}


def nulos_oracle(cur, colunas):
    cur.execute(f"SELECT /* {TAG} */ " + ", ".join(f"COUNT(*) - COUNT({c})" for c in colunas)
                + f" FROM {Bench.TABELA_ORACLE}")
    return dict(zip(colunas, cur.fetchone()))


def nulos_bq(client, table_id, colunas):
    l = bq_query(client, "SELECT " + ", ".join(f"COUNTIF({c} IS NULL) AS {c}" for c in colunas)
                 + f" FROM `{table_id}`")[0]
    return {c: l[c] for c in colunas}


def main():
    p = argparse.ArgumentParser(description="Fidelidade origem (Oracle) x destino (BigQuery).")
    p.add_argument("--cenario", required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--abordagens", default="cdc,legado")
    p.add_argument("--limite-completo", type=int, default=50000, help="Até N linhas compara todos os valores")
    p.add_argument("--amostra", type=int, default=2000, help="Linhas sorteadas para comparar valores (tabelas grandes)")
    args = p.parse_args()

    colunas, pk = colunas_tabela()
    conn = conectar_leitura()
    cur = conn.cursor()
    cur.arraysize = 5000
    client = bq_client()
    dml = ler_json(nome_resultado("dml", args.cenario, args.rep))

    k_origem = chaves_oracle(cur, pk)
    # Chaves sempre comparadas por inteiro. Em tabelas grandes, os valores só numa amostra sorteada + as chaves
    # alteradas pelo carga_dml.py (evita carregar GBs na memória); a amostra exige PK simples
    completo = len(k_origem) <= args.limite_completo or len(pk) > 1
    if completo:
        amostra = None
        logger.info(f"{len(k_origem)} linhas na origem: comparação completa de valores.")
    else:
        alteradas = {tuple(normalizar(v) for v in k) for k in (dml["updates"] + dml["inserts"])} if dml else set()
        sorteadas = random.Random(args.rep).sample(sorted(k_origem), min(args.amostra, len(k_origem)))
        amostra = sorted((set(sorteadas) | alteradas) & k_origem)
        logger.info(f"{len(k_origem)} linhas na origem: valores comparados em {len(amostra)} chaves "
                    f"({len(sorteadas)} sorteadas + {len(alteradas)} alteradas pela carga).")
    origem = linhas_oracle(cur, colunas, pk, amostra)
    n_origem = nulos_oracle(cur, colunas)
    conn.close()
    tabelas = {"cdc": Bench.BQ_TABELA_CDC, "legado": Bench.BQ_TABELA_LEGADO}

    for abordagem in args.abordagens.split(","):
        table_id = bq_table_id(client, tabelas[abordagem])
        try:
            k_destino, duplicadas = chaves_bq(client, table_id, pk)
            destino = linhas_bq(client, table_id, colunas, pk, amostra)
            n_destino = nulos_bq(client, table_id, colunas)
        except Exception as e:
            logger.error(f"[{abordagem}] Não foi possível ler {table_id}: {e}")
            continue
        faltando = sorted(k_origem - k_destino)
        sobrando = sorted(k_destino - k_origem)
        por_coluna = {c: 0 for c in colunas if c not in pk}
        divergentes = []
        for k, reg in origem.items():
            if k not in destino:
                continue
            dif = [c for c in por_coluna if reg[c] != destino[k][c]]
            for c in dif:
                por_coluna[c] += 1
            if dif:
                divergentes.append({"chave": k, "colunas": {c: [reg[c], destino[k][c]] for c in dif}})

        linha = {"cenario": args.cenario, "rep": args.rep, "abordagem": abordagem,
                 "modo": "completo" if completo else f"amostra_{len(amostra)}",
                 "linhas_origem": len(k_origem), "linhas_destino": len(k_destino) + duplicadas,
                 "duplicadas_destino": duplicadas, "faltando": len(faltando), "sobrando": len(sobrando),
                 "linhas_comparadas": len(origem), "divergentes": len(divergentes),
                 "colunas_com_divergencia": sum(1 for n in por_coluna.values() if n),
                 "nulos_origem_total": sum(n_origem.values()), "nulos_destino_total": sum(n_destino.values()),
                 "colunas_nulos_diferentes": sum(1 for c in colunas if n_origem[c] != n_destino[c])}
        if dml:
            def chaves(lista):
                return [tuple(normalizar(v) for v in k) for k in lista]
            upd, ins, dele = chaves(dml["updates"]), chaves(dml["inserts"]), chaves(dml["deletes"])
            # UPDATE propagado = a coluna alterada pela carga tem no destino o mesmo valor da origem
            # (comparar a linha inteira misturaria outras divergências, como o NULL -> 0 do legado)
            col_upd = Bench.PERFIL["coluna_update"]
            linha["dml_updates_ok"] = sum(1 for k in upd if k in destino and k in origem
                                          and destino[k].get(col_upd) == origem[k].get(col_upd))
            linha["dml_inserts_ok"] = sum(1 for k in ins if k in k_destino)
            linha["dml_deletes_ok"] = sum(1 for k in dele if k not in k_destino)
            linha["dml_total"] = f"{len(upd)}/{len(ins)}/{len(dele)}"
        append_csv("fidelidade", linha)
        salvar_json(nome_resultado("fidelidade", args.cenario, args.rep) + f"_{abordagem}", {
            "divergencias_por_coluna": {c: n for c, n in por_coluna.items() if n},
            "nulos": {c: [n_origem[c], n_destino[c]] for c in colunas if n_origem[c] != n_destino[c]},
            "faltando": faltando[:200], "sobrando": sobrando[:200], "divergentes": divergentes[:100]})

        ok = not (faltando or sobrando or divergentes or duplicadas)
        (logger.success if ok else logger.warning)(
            f"[{abordagem}] origem={len(k_origem)} destino={linha['linhas_destino']} faltando={len(faltando)} "
            f"sobrando={len(sobrando)} divergentes={len(divergentes)}/{len(origem)} "
            f"(colunas afetadas: {linha['colunas_com_divergencia']}) duplicadas={duplicadas}"
            + (f" | DML ok: upd {linha['dml_updates_ok']}, ins {linha['dml_inserts_ok']}, del {linha['dml_deletes_ok']} "
               f"de {linha['dml_total']}" if dml else ""))


if __name__ == "__main__":
    main()
