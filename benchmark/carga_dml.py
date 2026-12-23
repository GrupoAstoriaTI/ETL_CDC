"""
Aplica UPDATE/INSERT/DELETE controlados na tabela de origem (carga de trabalho dos cenários). INSERTs clonam
linhas reais com chave nova; o efeito dos triggers do Winthor vem de common.PERFIS. As chaves afetadas vão
para resultados/dml/ (usadas pelo fidelidade.py).

Uso:
  python benchmark/carga_dml.py --tabela SCHEMA.TABELA --cenario B --rep 1 --updates 100 --inserts 50 --deletes 20
  python benchmark/carga_dml.py --tabela SCHEMA.TABELA --cenario ESCALA --rep 0 --aumentar 100000
  (--simular faz ROLLBACK no final)
"""
import argparse
import random
import time

from common import Bench, agora, append_csv, conectar_dml, iso, logger, nome_resultado, salvar_json

LOTE = 5000


def metadados(cur):
    """Todas as colunas da tabela (inclusive as não replicadas) e a chave primária, ou a única se não houver PK."""
    cur.execute("""SELECT column_name, data_type, data_precision FROM all_tab_columns
                   WHERE owner = :1 AND table_name = :2 ORDER BY column_id""", (Bench.SCHEMA_ORACLE, Bench.NOME_TABELA))
    colunas = [(c, t, p) for c, t, p in cur]
    cur.execute("""SELECT cc.column_name FROM all_constraints c
                   JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name
                   WHERE c.owner = :1 AND c.table_name = :2 AND c.constraint_type IN ('P', 'U')
                   ORDER BY DECODE(c.constraint_type, 'P', 0, 1), c.constraint_name, cc.position""",
                (Bench.SCHEMA_ORACLE, Bench.NOME_TABELA))
    pk = []
    for (col,) in cur:
        if col in pk:
            break
        pk.append(col)
    return colunas, pk


def sortear_chaves(cur, pk, quantidade):
    if quantidade <= 0:
        return []
    cols = ", ".join(pk)
    nulos = " AND ".join(f"{c} IS NOT NULL" for c in pk)
    cur.execute(f"SELECT {cols} FROM (SELECT {cols} FROM {Bench.TABELA_ORACLE} WHERE {nulos} "
                f"ORDER BY DBMS_RANDOM.VALUE) WHERE ROWNUM <= :1", [quantidade])
    return [tuple(l) for l in cur]


def novas_chaves(cur, pk, precisoes, origens, rnd):
    """Uma chave inexistente para cada linha de origem a ser clonada."""
    if len(pk) == 1:
        # Chave simples: sequência a partir do maior valor existente
        cur.execute(f"SELECT NVL(MAX({pk[0]}), 0) FROM {Bench.TABELA_ORACLE}")
        base = cur.fetchone()[0]
        return [(base + i + 1,) for i in range(len(origens))]
    # Chave composta (ex: CODUSUR+CODFORNEC): mantém as primeiras colunas da linha de origem e sorteia a última
    cur.execute(f"SELECT {', '.join(pk)} FROM {Bench.TABELA_ORACLE}")
    usadas = {tuple(l) for l in cur}
    maximo = 10 ** (precisoes[-1] or 9) - 1
    novas = []
    for origem in origens:
        while True:
            chave = tuple(origem[:-1]) + (rnd.randint(1, maximo),)
            if chave not in usadas:
                usadas.add(chave)
                novas.append(chave)
                break
    return novas


def main():
    p = argparse.ArgumentParser(description="Aplica INSERT/UPDATE/DELETE controlados na tabela de origem.")
    p.add_argument("--cenario", required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--updates", type=int, default=0)
    p.add_argument("--inserts", type=int, default=0)
    p.add_argument("--deletes", type=int, default=0)
    p.add_argument("--aumentar", type=int, default=0, help="Insere N linhas clonadas (cenário de escala)")
    p.add_argument("--commit", choices=["unico", "por-operacao"], default="unico",
                   help="Um COMMIT no final (padrão) ou um por operação")
    p.add_argument("--semente", type=int, default=None, help="Semente aleatória (reprodutibilidade)")
    p.add_argument("--simular", action="store_true", help="Executa e faz ROLLBACK no final")
    args = p.parse_args()

    semente = args.semente if args.semente is not None else int(time.time())
    rnd = random.Random(semente)
    conn = conectar_dml()
    cur = conn.cursor()
    colunas, pk = metadados(cur)
    if not pk:
        logger.error(f"{Bench.TABELA_ORACLE} não tem chave primária/única: não é possível gerar a carga.")
        return
    coluna_update = Bench.PERFIL["coluna_update"]
    if (args.updates and not coluna_update):
        logger.error(f"Tabela {Bench.TABELA_ORACLE} sem perfil em common.PERFIS (coluna_update).")
        return
    precisoes = {c: p for c, _, p in colunas}
    cur.execute(f"SELECT COUNT(*) FROM {Bench.TABELA_ORACLE}")
    total = cur.fetchone()[0]
    logger.info(f"{Bench.TABELA_ORACLE}: {total} linhas, chave {pk}, {len(colunas)} colunas (semente {semente}).")

    total_ins = args.inserts + args.aumentar
    if args.updates + args.deletes > total:
        logger.error("Quantidade de updates + deletes maior que o número de linhas da tabela.")
        return
    alvo = sortear_chaves(cur, pk, args.updates + args.deletes)
    rnd.shuffle(alvo)
    upd, dele = alvo[:args.updates], alvo[args.updates:]
    # Modelos para os INSERT, excluindo as linhas que serão apagadas
    modelos = [k for k in sortear_chaves(cur, pk, min(total, 2000)) if k not in set(dele)] if total_ins else []
    origens = [rnd.choice(modelos) for _ in range(total_ins)]
    ins = novas_chaves(cur, pk, [precisoes[c] for c in pk], origens, rnd)

    onde = " AND ".join(f"{c} = :{i + 1}" for i, c in enumerate(pk))
    sql_upd = f"UPDATE {Bench.TABELA_ORACLE} SET {coluna_update} = SYSDATE WHERE {onde}" if coluna_update else None
    sql_del = f"DELETE FROM {Bench.TABELA_ORACLE} WHERE {onde}"
    nomes = [c for c, _, _ in colunas]
    n = len(pk)
    valores = []
    for c in nomes:
        if c in pk:
            valores.append(f":{pk.index(c) + 1}")
        elif c in Bench.PERFIL["sysdate_no_insert"]:
            valores.append("SYSDATE")
        else:
            valores.append(f"o.{c}")
    onde_origem = " AND ".join(f"o.{c} = :{n + i + 1}" for i, c in enumerate(pk))
    sql_ins = (f"INSERT INTO {Bench.TABELA_ORACLE} ({', '.join(nomes)}) "
               f"SELECT {', '.join(valores)} FROM {Bench.TABELA_ORACLE} o WHERE {onde_origem}")
    binds_ins = [tuple(nova) + tuple(orig) for nova, orig in zip(ins, origens)]

    def aplicar(sql, binds, rotulo, commit_por_lote=False):
        if not binds:
            return
        if args.commit == "por-operacao":
            for b in binds:
                cur.execute(sql, b)
                if not args.simular:
                    conn.commit()
        else:
            for i in range(0, len(binds), LOTE):
                cur.executemany(sql, binds[i:i + LOTE])
                if commit_por_lote and not args.simular:
                    conn.commit()  # carga de volume: commits por lote para não gerar uma transação gigante
        logger.info(f"{len(binds)} {rotulo} aplicados.")

    inicio = agora()
    t0 = time.perf_counter()
    aplicar(sql_upd, upd, "UPDATE")
    aplicar(sql_ins, binds_ins, "INSERT", commit_por_lote=bool(args.aumentar))
    aplicar(sql_del, dele, "DELETE")
    if args.simular:
        conn.rollback()
        logger.warning("Modo --simular: ROLLBACK executado, nenhuma alteração foi gravada.")
    else:
        conn.commit()
    fim = agora()
    duracao = time.perf_counter() - t0
    cur.execute(f"SELECT COUNT(*) FROM {Bench.TABELA_ORACLE}")
    linhas_final = cur.fetchone()[0]
    conn.close()
    if args.simular:
        logger.info(f"Simulação: {len(upd)} UPDATE, {len(ins)} INSERT, {len(dele)} DELETE em {duracao:.2f} s.")
        return

    salvar_json(nome_resultado("dml", args.cenario, args.rep), {
        "semente": semente, "pk": pk, "inicio_utc": iso(inicio), "commit_utc": iso(fim),
        "updates": upd, "inserts": ins, "deletes": dele,
    })
    append_csv("carga_dml", {"cenario": args.cenario, "rep": args.rep, "inicio_utc": iso(inicio),
                             "commit_utc": iso(fim), "duracao_s": round(duracao, 3), "updates": len(upd),
                             "inserts": len(ins), "deletes": len(dele), "commit": args.commit,
                             "linhas_final": linhas_final, "semente": semente})
    logger.success(f"Carga aplicada: {len(upd)} UPDATE, {len(ins)} INSERT, {len(dele)} DELETE em {duracao:.2f} s. "
                   f"Linhas na origem: {linhas_final}. COMMIT em {iso(fim)}")


if __name__ == "__main__":
    main()
