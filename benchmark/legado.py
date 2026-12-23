"""
Executa o ETL legado (winthor/etl) em modo Full Load (update_format="LOTE") e mede tempo, CPU e RAM.
Faz o papel do script que o gaetl.py geraria, importando o legado sem alterá-lo; os shims necessários
estão comentados no código (ameaça à validade no TCC).

Uso:
  python benchmark/legado.py --tabela SCHEMA.TABELA --cenario A --rep 1
  python benchmark/legado.py --tabela SCHEMA.TABELA --cenario C --rep 1 --intervalo-min 5 --duracao-min 30
"""
import sys

sys.dont_write_bytecode = True  # antes de qualquer import do legado: nada é gravado em winthor/etl

import argparse
import os
import threading
import time
import types

from common import BASE_DIR, Bench, agora, append_csv, dsn_pdb, iso, logger, settings

LEGADO_DIR = BASE_DIR / "winthor" / "etl"


def instalar_driver_compativel():
    """cx_Oracle 8.3 não instala no Python 3.13: registra um módulo 'cx_Oracle' sobre o python-oracledb
    (sucessor oficial, modo thin, mesma API), sem mudar as consultas do legado."""
    try:
        import cx_Oracle  # noqa: F401  (se estiver instalado, usa o driver original)
        logger.info("Driver cx_Oracle original encontrado e utilizado.")
        return "cx_Oracle"
    except ImportError:
        pass
    import oracledb
    shim = types.ModuleType("cx_Oracle")
    shim.DatabaseError = oracledb.DatabaseError
    shim.ProgrammingError = oracledb.ProgrammingError
    shim.init_oracle_client = oracledb.init_oracle_client
    # cx_Oracle.connect(user, password, dsn) -> oracledb aceita esses argumentos apenas por nome
    shim.connect = lambda user, password, dsn: oracledb.connect(user=user, password=password, dsn=dsn)
    sys.modules["cx_Oracle"] = shim
    logger.warning(f"cx_Oracle indisponível: usando python-oracledb {oracledb.__version__} (modo thin) com a mesma API.")
    return f"oracledb {oracledb.__version__}"


def preparar_ambiente():
    if not Bench.LEGADO_PASSWORD:
        logger.error("BENCH_LEGADO_PASSWORD não definida em benchmark/bench.env.")
        sys.exit(1)
    # A classe Oracle do legado lê estas variáveis; definidas aqui têm prioridade sobre o load_dotenv() dele.
    # Usuário próprio (BENCH_LEGADO) separa o consumo do legado do Debezium nas views V$.
    os.environ["ORACLE_USER"] = Bench.LEGADO_USER
    os.environ["ORACLE_PASSWORD"] = Bench.LEGADO_PASSWORD
    os.environ["ORACLE_HOST"] = Bench.ORACLE_HOST
    os.environ["ORACLE_PORT"] = str(Bench.ORACLE_PORT)
    os.environ["ORACLE_SERVICE_NAME"] = settings.ORACLE_SERVICE_NAME
    os.environ.pop("ORACLE_HOME", None)  # sem Instant Client: modo thin
    # GOOGLE_APPLICATION_CREDENTIALS já foi normalizada para caminho absoluto pelo utils.config

    driver = instalar_driver_compativel()
    sys.path.insert(0, str(LEGADO_DIR))
    import classes.Logger as legado_logger

    # O Logger do legado faz um POST HTTP numa API externa a cada etapa; desviado para o console para
    # não chamar a API de produção nem somar latência de rede ao tempo medido
    def log_console(self, type, message, app_name="GAETL"):
        logger.info(f"[legado:{type}] {message}")
        return True

    legado_logger.Logger.add = log_console
    from classes.Table import Table
    return Table, driver


class MonitorProcesso:
    """Amostra CPU e memória (RSS) do próprio processo enquanto o ETL roda."""

    def __init__(self, intervalo=0.2):
        import psutil
        self.proc = psutil.Process()
        self.intervalo = intervalo
        self.pico_rss = 0
        self._parar = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        while not self._parar.is_set():
            self.pico_rss = max(self.pico_rss, self.proc.memory_info().rss)
            time.sleep(self.intervalo)

    def __enter__(self):
        self.cpu_ini = self.proc.cpu_times()
        self.rss_ini = self.proc.memory_info().rss
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._parar.set()
        self._thread.join()
        cpu = self.proc.cpu_times()
        self.cpu_s = (cpu.user - self.cpu_ini.user) + (cpu.system - self.cpu_ini.system)


def converter_datatype_gaetl(data_type, data_scale):
    """Cópia de gaetl.converter_datatype (o gaetl.py executa argparse no import). Lá DATA_SCALE vem do pandas:
    NUMBER sem escala chega como NaN, as comparações falham e a coluna vira STRING — comportamento mantido."""
    if data_type == "DATE":
        return "DATETIME"
    if data_type in ("CLOB", "CHAR", "XMLTYPE", "VARCHAR2", "LONG", "NVARCHAR2", "ROWID"):
        return "STRING"
    if data_type in ("BLOB", "RAW"):
        return "BYTES"
    if data_type == "TIMESTAMP(6)":
        return "DATETIME"
    if data_type == "NUMBER" and data_scale is not None and data_scale == 0:
        return "INTEGER"
    if data_type == "NUMBER" and data_scale is not None and data_scale > 0:
        return "FLOAT"
    return "STRING"


def gerar_schema_gaetl():
    """Schema do BigQuery como o gaetl.py geraria, restrito às colunas do columns.json (as mesmas do CDC)."""
    from google.cloud import bigquery
    from common import TAG, colunas_tabela, conectar_leitura
    colunas, _ = colunas_tabela()
    conn = conectar_leitura()
    cur = conn.cursor()
    cur.execute(f"""SELECT /* {TAG} */ column_name, data_type, data_scale FROM all_tab_columns
                    WHERE owner = :1 AND table_name = :2""", (Bench.SCHEMA_ORACLE, Bench.NOME_TABELA))
    tipos = {c: converter_datatype_gaetl(t, s) for c, t, s in cur}
    conn.close()
    faltando = [c for c in colunas if c not in tipos]
    if faltando:
        logger.error(f"Colunas do columns.json que não existem em {Bench.TABELA_ORACLE}: {faltando}")
        sys.exit(1)
    schema = [bigquery.SchemaField(name=c, field_type=tipos[c]) for c in colunas]
    # UPD_TIMESTAMP é o carimbo de atualização que o Table.transform acrescenta em toda carga
    schema.append(bigquery.SchemaField(name="UPD_TIMESTAMP", field_type="STRING"))
    contagem = {}
    for f in schema:
        contagem[f.field_type] = contagem.get(f.field_type, 0) + 1
    logger.success(f"Schema do legado gerado (regras do gaetl.py): {len(schema)} colunas {contagem}")
    return schema


def executar_uma_vez(Table, schema, args, execucao, driver):
    table_id = f"{settings.GCP_PROJECT_ID}.{settings.BIGQUERY_DATASET}.{Bench.BQ_TABELA_LEGADO}"
    # Mesmo SELECT que o gaetl.py geraria (todas as colunas, sem filtro: Full Load)
    colunas = ",\n    ".join(f.name for f in schema if f.name != "UPD_TIMESTAMP")
    sql = f"SELECT\n    {colunas}\nFROM\n    {Bench.TABELA_ORACLE}"

    inicio = agora()
    status, erro = "ok", ""
    with MonitorProcesso() as mon:
        try:
            tabela = Table(
                table_id=table_id,
                sql=sql,
                schema=list(schema),
                update_format="LOTE",
                delete_column=None,
                partition_field=None,
                clusters=None,
                temp_table=True,
                if_exists="replace",
                dynamic_update_fields=(None, None, None, None),
                connection_type="ORACLE",
                transform_function=None,
            )
            tabela.run()
            tabela.oracle.close()
        except Exception as e:
            status, erro = "erro", str(e)[:300]
            logger.error(f"Execução {execucao} do legado falhou: {e}", exc_info=True)
    fim = agora()

    linha = {"cenario": args.cenario, "rep": args.rep, "abordagem": "legado", "execucao": execucao,
             "inicio_utc": iso(inicio), "fim_utc": iso(fim), "duracao_s": round((fim - inicio).total_seconds(), 3),
             "cpu_s": round(mon.cpu_s, 3), "pico_rss_mb": round(mon.pico_rss / 1024**2, 1),
             "status": status, "erro": erro, "driver": driver}
    append_csv("execucoes", linha)
    nivel = logger.success if status == "ok" else logger.error
    nivel(f"Legado execução {execucao}: {linha['duracao_s']} s, CPU {linha['cpu_s']} s, pico RAM {linha['pico_rss_mb']} MB ({status})")
    return status == "ok"


def main():
    p = argparse.ArgumentParser(description="Executa o ETL legado (Full Load) e mede tempo/CPU/RAM.")
    p.add_argument("--cenario", required=True)
    p.add_argument("--rep", type=int, required=True)
    p.add_argument("--intervalo-min", type=float, default=0,
                   help="Repete a carga a cada N minutos (simula o agendamento do legado). 0 = uma execução")
    p.add_argument("--duracao-min", type=float, default=0, help="Tempo total do modo agendado")
    args = p.parse_args()

    # Schema montado antes de importar o legado e fora da medição: no legado ele é gerado uma única vez pelo gaetl.py
    schema = gerar_schema_gaetl()
    Table, driver = preparar_ambiente()
    logger.info(f"ETL legado: origem {Bench.TABELA_ORACLE} ({Bench.LEGADO_USER}@{dsn_pdb()}) -> "
                f"BigQuery {settings.BIGQUERY_DATASET}.{Bench.BQ_TABELA_LEGADO}")

    if args.intervalo_min <= 0:
        sys.exit(0 if executar_uma_vez(Table, schema, args, 1, driver) else 1)

    # Modo agendado: dispara a cada intervalo (como um cron), sem sobrepor execuções
    limite = time.monotonic() + args.duracao_min * 60
    execucao = 0
    try:
        while time.monotonic() < limite:
            execucao += 1
            disparo = time.monotonic()
            executar_uma_vez(Table, schema, args, execucao, driver)
            espera = args.intervalo_min * 60 - (time.monotonic() - disparo)
            if espera > 0 and time.monotonic() + espera < limite:
                logger.info(f"Próxima execução do legado em {espera:.0f} s.")
                time.sleep(espera)
            elif espera <= 0:
                logger.warning("A execução demorou mais que o intervalo: a próxima começa imediatamente.")
            else:
                break
    except KeyboardInterrupt:
        logger.warning("Modo agendado interrompido via console.")
    logger.info(f"Modo agendado encerrado após {execucao} execução(ões).")


if __name__ == "__main__":
    main()
