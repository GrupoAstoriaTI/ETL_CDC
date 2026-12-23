"""
Marca início/fim de um cenário e mede, na janela (fim - início), o consumo no Oracle e o custo no BigQuery.

Uso: python benchmark/cenario.py {inicio|fim|custo} --cenario B --rep 1
  ('custo' recalcula só o BigQuery depois: o INFORMATION_SCHEMA pode atrasar alguns minutos)

Oracle: V$SQL por usuário, V$SESSTAT das sessões abertas (útil para o Debezium, cuja sessão fica aberta o
tempo todo), V$SYSSTAT e V$ARCHIVED_LOG (redo/archives). BigQuery: jobs, bytes e slot-ms por abordagem.
"""
import argparse
import sys
from datetime import timedelta

from common import (TAG, Bench, agora, append_csv, bq_client, bq_query, conectar_monitor, iso, janela, nome_resultado,
                    ler_json, logger, salvar_json, settings)

USUARIOS = {
    settings.ORACLE_USER.upper(): "cdc",      # Debezium (LogMiner)
    Bench.LEGADO_USER.upper(): "legado",      # ETL Full Load
    Bench.DML_USER.upper(): "carga",          # alterações aplicadas pelo benchmark
}

ESTATISTICAS_SESSAO = (
    "CPU used by this session",          # centésimos de segundo
    "session logical reads",
    "physical reads",
    "redo size",
    "bytes sent via SQL*Net to client",
)

ESTATISTICAS_INSTANCIA = ("redo size", "redo writes", "user commits", "physical reads", "session logical reads")


def _in_binds(prefixo, valores):
    nomes = [f":{prefixo}{i}" for i in range(len(valores))]
    return ", ".join(nomes), {f"{prefixo}{i}": v for i, v in enumerate(valores)}


def snapshot_oracle():
    conn = conectar_monitor()
    cur = conn.cursor()
    users_sql, users_bind = _in_binds("u", list(USUARIOS))
    dados = {"ts_utc": iso(agora()), "vsql": {}, "sessoes": {}, "instancia": {}, "archive": {}}

    # Agrupado pelo usuário que fez o parse; o filtro pelo TAG exclui as consultas deste script
    cur.execute(f"""
        SELECT /* {TAG} */ parsing_schema_name, COUNT(*), SUM(executions), SUM(buffer_gets),
               SUM(disk_reads), SUM(cpu_time), SUM(elapsed_time), SUM(rows_processed)
        FROM v$sql
        WHERE parsing_schema_name IN ({users_sql})
          AND sql_text NOT LIKE '%{TAG}%'
        GROUP BY parsing_schema_name""", users_bind)
    for user, cursores, execs, gets, disk, cpu, elapsed, rows in cur:
        dados["vsql"][user] = {
            "cursores": cursores, "execucoes": execs or 0, "leituras_logicas": gets or 0,
            "leituras_fisicas": disk or 0, "cpu_s": (cpu or 0) / 1e6, "tempo_s": (elapsed or 0) / 1e6,
            "linhas": rows or 0,
        }

    stats_sql, stats_bind = _in_binds("s", list(ESTATISTICAS_SESSAO))
    cur.execute(f"""
        SELECT /* {TAG} */ s.username, n.name, SUM(st.value), COUNT(DISTINCT s.sid)
        FROM v$sesstat st
        JOIN (SELECT DISTINCT statistic#, name FROM v$statname) n ON n.statistic# = st.statistic#
        JOIN v$session s ON s.sid = st.sid  -- SID é único na instância; o CON_ID difere entre as views no CDB
        WHERE s.username IN ({users_sql})
          AND n.name IN ({stats_sql})
          AND s.sid <> SYS_CONTEXT('USERENV', 'SID')
        GROUP BY s.username, n.name""", {**users_bind, **stats_bind})
    for user, nome, valor, sessoes in cur:
        dados["sessoes"].setdefault(user, {"sessoes_abertas": sessoes})[nome] = valor or 0

    inst_sql, inst_bind = _in_binds("i", list(ESTATISTICAS_INSTANCIA))
    cur.execute(f"SELECT /* {TAG} */ name, value FROM v$sysstat WHERE name IN ({inst_sql})", inst_bind)
    dados["instancia"] = {nome: valor for nome, valor in cur}

    cur.execute(f"""
        SELECT /* {TAG} */ COUNT(*), NVL(SUM(blocks * block_size), 0)
        FROM v$archived_log WHERE dest_id = (SELECT MIN(dest_id) FROM v$archived_log)""")
    qtd, bytes_ = cur.fetchone()
    cur.execute(f"SELECT /* {TAG} */ COUNT(*) FROM v$log_history")
    dados["archive"] = {"archives": qtd, "archive_bytes": bytes_, "trocas_de_log": cur.fetchone()[0]}

    conn.close()
    logger.success("Fotografia do Oracle coletada (V$SQL, V$SESSTAT, V$SYSSTAT, V$ARCHIVED_LOG).")
    return dados


def diferenca_oracle(cenario, rep, ini, fim):
    linhas = []

    def add(fonte, sujeito, metrica, v_ini, v_fim):
        delta = (v_fim or 0) - (v_ini or 0)
        if delta < 0:
            # Cursor removido da shared pool ou sessão encerrada entre as fotografias
            logger.warning(f"Delta negativo em {fonte}/{sujeito}/{metrica}: {delta}. Valor descartado (cursor/sessão saiu da memória).")
            delta = None
        linhas.append({"cenario": cenario, "rep": rep, "fonte": fonte, "abordagem": sujeito,
                       "metrica": metrica, "delta": delta})

    for user, papel in USUARIOS.items():
        a, b = ini["vsql"].get(user, {}), fim["vsql"].get(user, {})
        for metrica in ("execucoes", "leituras_logicas", "leituras_fisicas", "cpu_s", "tempo_s", "linhas"):
            add("v$sql", papel, metrica, a.get(metrica), b.get(metrica))
        a, b = ini["sessoes"].get(user, {}), fim["sessoes"].get(user, {})
        if a and b:
            for metrica in ESTATISTICAS_SESSAO:
                add("v$sesstat", papel, metrica, a.get(metrica), b.get(metrica))
    for metrica in ESTATISTICAS_INSTANCIA:
        add("v$sysstat", "instancia", metrica, ini["instancia"].get(metrica), fim["instancia"].get(metrica))
    for metrica in ("archives", "archive_bytes", "trocas_de_log"):
        add("v$archived_log", "instancia", metrica, ini["archive"].get(metrica), fim["archive"].get(metrica))
    return linhas


def classificar_job(texto):
    if Bench.BQ_TABELA_LEGADO.lower() in texto:
        return "legado"
    if Bench.BQ_TABELA_CDC.lower() in texto:
        return "cdc"
    return "outros"


def jobs_pela_api(client, inicio, fim):
    """Fallback sem permissão no INFORMATION_SCHEMA: jobs da própria conta (a mesma do legado e do CDC).
    Só lista jobs de nível superior; o custo de um SCRIPT (transação do legado) já inclui os filhos."""
    jobs = []
    for j in client.list_jobs(min_creation_time=inicio, max_creation_time=fim):
        if (j.labels or {}).get("bench"):
            continue
        destino = getattr(j, "destination", None)
        referenciadas = [t.table_id for t in (getattr(j, "referenced_tables", None) or [])]
        texto = ",".join([destino.table_id if destino else ""] + referenciadas + [getattr(j, "query", "") or ""])
        jobs.append({
            "job_id": j.job_id, "job_type": j.job_type.upper(), "statement_type": getattr(j, "statement_type", None),
            "creation_time": j.created, "end_time": j.ended,
            "bytes_processados": getattr(j, "total_bytes_processed", None) or 0,
            "bytes_faturados": getattr(j, "total_bytes_billed", None) or 0,
            "slot_ms": getattr(j, "slot_millis", None) or 0,
            "tabelas": texto.lower(),
        })
    logger.success(f"{len(jobs)} jobs do BigQuery obtidos pela API jobs.list (sem permissão para o INFORMATION_SCHEMA).")
    return jobs


def custo_bigquery(cenario, rep):
    inicio, fim = janela(cenario, rep)
    if not inicio or not fim:
        logger.error(f"Cenário {cenario} rep {rep} sem marcadores de início e fim em resultados/marcadores.csv.")
        sys.exit(1)

    from google.api_core.exceptions import Forbidden
    from google.cloud import bigquery
    client = bq_client()
    regiao = (client.get_dataset(f"{client.project}.{settings.BIGQUERY_DATASET}").location or "US").lower()
    params = [bigquery.ScalarQueryParameter("inicio", "TIMESTAMP", inicio),
              # margem para jobs disparados logo antes do marcador de fim
              bigquery.ScalarQueryParameter("fim", "TIMESTAMP", fim + timedelta(seconds=5))]

    jobs = None
    for view in ("JOBS_BY_PROJECT", "JOBS_BY_USER", "API"):
        if view == "API":
            jobs = jobs_pela_api(client, inicio, fim + timedelta(seconds=5))
            break
        sql = f"""
            SELECT job_id, job_type, statement_type, creation_time, end_time,
                   IFNULL(total_bytes_processed, 0) AS bytes_processados,
                   IFNULL(total_bytes_billed, 0) AS bytes_faturados,
                   IFNULL(total_slot_ms, 0) AS slot_ms,
                   LOWER(CONCAT(IFNULL(destination_table.table_id, ''), ',',
                         ARRAY_TO_STRING(ARRAY(SELECT table_id FROM UNNEST(referenced_tables)), ','))) AS tabelas
            FROM `{client.project}.region-{regiao}.INFORMATION_SCHEMA.{view}`
            WHERE creation_time BETWEEN @inicio AND @fim
              AND IFNULL(statement_type, '') != 'SCRIPT'  -- o job pai repete o custo dos filhos
              AND NOT EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'bench')
            ORDER BY creation_time"""
        try:
            jobs = bq_query(client, sql, params)
            logger.success(f"{len(jobs)} jobs do BigQuery encontrados em INFORMATION_SCHEMA.{view} (região {regiao}).")
            break
        except Forbidden:
            logger.warning(f"Sem permissão para INFORMATION_SCHEMA.{view}; tentando a próxima visão.")
    if jobs is None:
        logger.error("A conta de serviço não pode ler o histórico de jobs (precisa de bigquery.jobs.list/listAll).")
        sys.exit(1)

    detalhe, resumo = [], {}
    for j in jobs:
        abordagem = classificar_job(j["tabelas"])
        detalhe.append({"cenario": cenario, "rep": rep, "abordagem": abordagem, "job_id": j["job_id"],
                        "tipo": j["job_type"], "comando": j["statement_type"] or "",
                        "criado": iso(j["creation_time"]),
                        "duracao_s": round((j["end_time"] - j["creation_time"]).total_seconds(), 3) if j["end_time"] else "",
                        "bytes_processados": j["bytes_processados"], "bytes_faturados": j["bytes_faturados"],
                        "slot_ms": j["slot_ms"], "tabelas": j["tabelas"]})
        r = resumo.setdefault(abordagem, {"jobs": 0, "jobs_load": 0, "jobs_query": 0, "bytes_processados": 0,
                                          "bytes_faturados": 0, "slot_ms": 0})
        r["jobs"] += 1
        r["jobs_load" if j["job_type"] == "LOAD" else "jobs_query"] += 1
        r["bytes_processados"] += j["bytes_processados"]
        r["bytes_faturados"] += j["bytes_faturados"]
        r["slot_ms"] += j["slot_ms"]

    append_csv("bigquery_jobs", detalhe)
    linhas = [{"cenario": cenario, "rep": rep, "abordagem": a, **v,
               "mb_processados": round(v["bytes_processados"] / 1024**2, 3),
               "mb_faturados": round(v["bytes_faturados"] / 1024**2, 3)} for a, v in resumo.items()]
    append_csv("bigquery", linhas)
    for l in linhas:
        logger.info(f"BigQuery [{l['abordagem']}]: {l['jobs']} jobs, {l['mb_processados']} MB processados, "
                    f"{l['mb_faturados']} MB faturados, {l['slot_ms']} slot-ms")
    if not linhas:
        logger.warning("Nenhum job do BigQuery na janela. O INFORMATION_SCHEMA pode levar alguns minutos: "
                       "rode depois 'python benchmark/cenario.py custo ...'.")


def main():
    p = argparse.ArgumentParser(description="Marca início/fim de cenário e coleta métricas do Oracle e do BigQuery.")
    p.add_argument("acao", choices=["inicio", "fim", "custo"])
    p.add_argument("--cenario", required=True, help="A (carga inicial), B (alterações), C (repouso)...")
    p.add_argument("--rep", type=int, required=True, help="Número da repetição")
    p.add_argument("--obs", default="", help="Observação livre (ex: 'legado isolado', '100k linhas')")
    p.add_argument("--sem-oracle", action="store_true", help="Não coletar métricas do Oracle")
    args = p.parse_args()
    nome = nome_resultado("snapshots", args.cenario, args.rep)

    if args.acao == "custo":
        custo_bigquery(args.cenario, args.rep)
        return

    ts = agora()
    if not args.sem_oracle:
        snap = snapshot_oracle()
        salvar_json(f"{nome}_{args.acao}", snap)
    append_csv("marcadores", {"cenario": args.cenario, "rep": args.rep, "rotulo": args.acao,
                              "ts_utc": iso(ts), "obs": args.obs})
    logger.success(f"Marcador '{args.acao}' registrado: cenário {args.cenario}, repetição {args.rep}, {iso(ts)}")

    if args.acao == "fim":
        inicio, _ = janela(args.cenario, args.rep)
        if inicio:
            logger.info(f"Duração do cenário: {(ts - inicio).total_seconds():.1f} s")
        if not args.sem_oracle:
            snap_ini = ler_json(f"{nome}_inicio")
            if snap_ini:
                linhas = diferenca_oracle(args.cenario, args.rep, snap_ini, snap)
                append_csv("oracle", linhas)
                for l in linhas:
                    if l["fonte"] == "v$sql" and l["metrica"] in ("leituras_logicas", "cpu_s") or l["fonte"] in ("v$sysstat", "v$archived_log") and l["metrica"] in ("redo size", "archive_bytes"):
                        logger.info(f"Oracle [{l['abordagem']}] {l['metrica']}: {l['delta']}")
            else:
                logger.warning("Fotografia de início não encontrada; diferenças do Oracle não calculadas.")
        custo_bigquery(args.cenario, args.rep)


if __name__ == "__main__":
    main()
