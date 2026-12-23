"""
Latência ponta a ponta: do COMMIT de uma alteração-sonda no Oracle até ela ficar visível no BigQuery.
Exige o consumer CDC e o legado em modo agendado (legado.py --intervalo-min) rodando em paralelo.

Uso: python benchmark/latencia.py --tabela SCHEMA.TABELA --cenario L --rep 1 --operacao insert --timeout-min 20
"""
import argparse
import random
import time
from datetime import datetime, timedelta

from google.cloud import bigquery

from carga_dml import metadados, novas_chaves, sortear_chaves
from common import (Bench, agora, append_csv, bq_client, bq_query, bq_table_id, conectar_dml, iso, logger)


def aplicar_sonda(operacao, rnd):
    conn = conectar_dml()
    cur = conn.cursor()
    tabela = Bench.TABELA_ORACLE
    colunas, pk = metadados(cur)
    onde = " AND ".join(f"{c} = :{i + 1}" for i, c in enumerate(pk))
    alvo = sortear_chaves(cur, pk, 1)[0]
    valor = None
    if operacao == "insert":
        precisoes = {c: p for c, _, p in colunas}
        chave = novas_chaves(cur, pk, [precisoes[c] for c in pk], [alvo], rnd)[0]
        nomes = [c for c, _, _ in colunas]
        valores = [f":{pk.index(c) + 1}" if c in pk else "SYSDATE" if c in Bench.PERFIL["sysdate_no_insert"]
                   else f"o.{c}" for c in nomes]
        onde_origem = " AND ".join(f"o.{c} = :{len(pk) + i + 1}" for i, c in enumerate(pk))
        cur.execute(f"INSERT INTO {tabela} ({', '.join(nomes)}) SELECT {', '.join(valores)} "
                    f"FROM {tabela} o WHERE {onde_origem}", tuple(chave) + tuple(alvo))
    elif operacao == "update":
        chave = alvo
        # Valor impossível de coincidir com dados reais: identifica a sonda no destino
        valor = datetime(1990, 1, 1) + timedelta(seconds=rnd.randint(0, 10**8))
        coluna = Bench.PERFIL["coluna_update"]
        set_onde = " AND ".join(f"{c} = :{i + 2}" for i, c in enumerate(pk))
        cur.execute(f"UPDATE {tabela} SET {coluna} = :1 WHERE {set_onde}", (valor,) + tuple(chave))
    else:
        chave = alvo
        cur.execute(f"DELETE FROM {tabela} WHERE {onde}", tuple(chave))
    conn.commit()
    # Commit e visibilidade usam o relógio do host: evita diferença de relógio com o container do Oracle
    t_commit = agora()
    conn.close()
    logger.success(f"Sonda '{operacao}' aplicada na chave {dict(zip(pk, chave))}, COMMIT em {iso(t_commit)}")
    return pk, tuple(chave), valor, t_commit


def visivel(client, table_id, operacao, pk, chave, valor):
    """insert: a linha existe; delete: a linha sumiu; update: coluna_update tem o valor da sonda."""
    params = [bigquery.ScalarQueryParameter(f"k{i}", "INT64", v) for i, v in enumerate(chave)]
    onde = " AND ".join(f"{c} = @k{i}" for i, c in enumerate(pk))
    coluna = Bench.PERFIL["coluna_update"]
    linhas = bq_query(client, f"SELECT {coluna} AS v FROM `{table_id}` WHERE {onde}", params)
    if operacao == "insert":
        return len(linhas) > 0
    if operacao == "delete":
        return len(linhas) == 0
    return any(l["v"] == valor for l in linhas)


def main():
    p = argparse.ArgumentParser(description="Latência ponta a ponta Oracle -> BigQuery (legado e CDC).")
    p.add_argument("--cenario", required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--operacao", choices=["insert", "update", "delete"], default="insert")
    p.add_argument("--abordagens", default="cdc,legado", help="cdc, legado ou cdc,legado")
    p.add_argument("--timeout-min", type=float, default=20)
    p.add_argument("--intervalo-s", type=float, default=2.0, help="Intervalo entre consultas ao BigQuery")
    args = p.parse_args()

    client = bq_client()
    tabelas = {"cdc": Bench.BQ_TABELA_CDC, "legado": Bench.BQ_TABELA_LEGADO}
    alvos = {a: bq_table_id(client, tabelas[a]) for a in args.abordagens.split(",")}
    for a, table_id in alvos.items():
        try:
            client.get_table(table_id)
        except Exception as e:
            logger.error(f"Tabela de destino da abordagem '{a}' indisponível ({table_id}): {e}")
            return

    pk, chave, valor, t_commit = aplicar_sonda(args.operacao, random.Random())
    pendentes = dict(alvos)
    limite = time.monotonic() + args.timeout_min * 60
    consultas = 0
    base = {"cenario": args.cenario, "rep": args.rep, "operacao": args.operacao,
            "chave": "|".join(str(v) for v in chave), "commit_utc": iso(t_commit)}
    while pendentes and time.monotonic() < limite:
        for abordagem, table_id in list(pendentes.items()):
            consultas += 1
            if visivel(client, table_id, args.operacao, pk, chave, valor):
                t_vis = agora()
                lat = (t_vis - t_commit).total_seconds()
                logger.success(f"[{abordagem}] mudança visível no BigQuery após {lat:.1f} s")
                append_csv("latencia", {**base, "abordagem": abordagem, "visivel_utc": iso(t_vis),
                                        "latencia_s": round(lat, 2), "status": "ok"})
                del pendentes[abordagem]
        if pendentes:
            time.sleep(args.intervalo_s)

    for abordagem in pendentes:
        logger.warning(f"[{abordagem}] mudança não apareceu em {args.timeout_min} min (timeout).")
        append_csv("latencia", {**base, "abordagem": abordagem, "visivel_utc": "", "latencia_s": "",
                                "status": "timeout"})
    logger.info(f"{consultas} consultas de verificação feitas no BigQuery.")


if __name__ == "__main__":
    main()
