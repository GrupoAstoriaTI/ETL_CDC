"""
Cenário A (carga inicial) do CDC: tempo desde o marcador 'inicio' até o destino ter a contagem de linhas da
origem (snapshot do Debezium + consumer). Registre o marcador logo antes de reiniciar o conector sem offsets.

Uso: python benchmark/aguardar_carga.py --cenario A --rep 1   (entre 'cenario.py inicio' e 'cenario.py fim')
"""
import argparse
import time

from google.api_core.exceptions import NotFound

from common import (TAG, Bench, agora, append_csv, bq_client, bq_query, bq_table_id, conectar_leitura, iso, janela,
                    logger)


def main():
    p = argparse.ArgumentParser(description="Aguarda o destino CDC atingir a contagem da origem e mede o tempo.")
    p.add_argument("--cenario", required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--abordagem", choices=["cdc", "legado"], default="cdc")
    p.add_argument("--timeout-min", type=float, default=60)
    p.add_argument("--intervalo-s", type=float, default=5)
    args = p.parse_args()

    inicio, _ = janela(args.cenario, args.rep)
    if not inicio:
        logger.error("Registre antes o marcador: python benchmark/cenario.py inicio --cenario ... --rep ...")
        return
    conn = conectar_leitura()
    cur = conn.cursor()
    cur.execute(f"SELECT /* {TAG} */ COUNT(*) FROM {Bench.TABELA_ORACLE}")
    esperado = cur.fetchone()[0]
    conn.close()

    client = bq_client()
    nome = Bench.BQ_TABELA_CDC if args.abordagem == "cdc" else Bench.BQ_TABELA_LEGADO
    table_id = bq_table_id(client, nome)
    logger.info(f"Aguardando {table_id} atingir {esperado} linhas (contando desde {iso(inicio)}).")

    limite = time.monotonic() + args.timeout_min * 60
    atual, status = 0, "timeout"
    while time.monotonic() < limite:
        try:
            atual = bq_query(client, f"SELECT COUNT(*) AS n FROM `{table_id}`")[0]["n"]
        except NotFound:
            atual = 0  # o consumer cria a tabela no primeiro lote
        if atual >= esperado:
            status = "ok"
            break
        logger.info(f"{atual}/{esperado} linhas no destino...")
        time.sleep(args.intervalo_s)

    fim = agora()
    duracao = (fim - inicio).total_seconds()
    append_csv("execucoes", {"cenario": args.cenario, "rep": args.rep, "abordagem": args.abordagem, "execucao": 1,
                             "inicio_utc": iso(inicio), "fim_utc": iso(fim), "duracao_s": round(duracao, 3),
                             "cpu_s": "", "pico_rss_mb": "", "status": status,
                             "erro": "" if status == "ok" else f"{atual}/{esperado} linhas", "driver": ""})
    (logger.success if status == "ok" else logger.warning)(
        f"[{args.abordagem}] carga inicial: {atual}/{esperado} linhas em {duracao:.1f} s ({status})")


if __name__ == "__main__":
    main()
