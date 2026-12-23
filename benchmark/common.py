"""Configuração e funções compartilhadas pelos scripts de benchmark (CDC x Full Load)."""
import csv
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parent
BASE_DIR = BENCH_DIR.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from dotenv import load_dotenv

# Variáveis BENCH_* do benchmark; carregadas antes do utils.config, sem conflito com o .env da raiz.
load_dotenv(BENCH_DIR / "bench.env")

from utils.config import settings  # noqa: E402  (carrega o .env da raiz)
from utils.logger import get_logger  # noqa: E402

logger = get_logger("benchmark")

RESULTADOS_DIR = BENCH_DIR / "resultados"
RESULTADOS_DIR.mkdir(exist_ok=True)

# Marca as consultas do próprio benchmark (comentário SQL) para excluí-las das métricas
TAG = "bench_monitor"


def _tabela_da_linha_de_comando():
    """Aceita '--tabela SCHEMA.TABELA' em qualquer script; o argumento é removido antes do argparse."""
    for i, arg in enumerate(sys.argv):
        if arg == "--tabela" and i + 1 < len(sys.argv):
            valor = sys.argv[i + 1]
            del sys.argv[i:i + 2]
            return valor
        if arg.startswith("--tabela="):
            del sys.argv[i]
            return arg.split("=", 1)[1]
    return None


# Os triggers do Winthor não foram importados; o perfil reproduz o efeito deles na carga de teste:
#   coluna_update: coluna alterada nos UPDATE de teste (recebe SYSDATE)
#   sysdate_no_insert: colunas que um trigger preenche com SYSDATE no INSERT
PERFIS = {
    "PCUSURFORNEC": {"coluna_update": "DTMXSALTER", "sysdate_no_insert": ["DTMXSALTER"]},
    # PCMOV: UPDATE simula um cancelamento (DTCANCEL); trigger GRAVAR_DTMOVLOG grava DTMOVLOG no INSERT
    "PCMOV": {"coluna_update": "DTCANCEL", "sysdate_no_insert": ["DTMOVLOG"]},
}


class Bench:
    # Precedência: --tabela > BENCH_TABELA_ORACLE
    TABELA_ORACLE = (_tabela_da_linha_de_comando() or os.getenv("BENCH_TABELA_ORACLE", "")).upper()
    # Vazio é aceito no import (coleta_infra/consolidar não usam tabela); validado em _exigir_tabela()
    SCHEMA_ORACLE, _, NOME_TABELA = TABELA_ORACLE.partition(".")
    PERFIL = PERFIS.get(NOME_TABELA, {"coluna_update": None, "sysdate_no_insert": []})
    # Chave no columns.json (schema em minúsculas, como o batch_processor monta)
    CHAVE_COLUMNS = f"{SCHEMA_ORACLE.lower()}.{NOME_TABELA}"

    # Host/porta do Oracle vistos pelos scripts (fora do Docker o hostname 'oracle-db' não resolve)
    ORACLE_HOST = os.getenv("BENCH_ORACLE_HOST", "localhost")
    ORACLE_PORT = os.getenv("BENCH_ORACLE_PORT", settings.ORACLE_PORT or "1521")

    # Dono da tabela: aplica a carga de trabalho
    DML_USER = os.getenv("BENCH_DML_USER", SCHEMA_ORACLE)
    DML_PASSWORD = os.getenv("BENCH_DML_PASSWORD")

    # Usuário próprio do ETL legado: separa o consumo dele do Debezium (C##CDCUSER) nas views V$
    LEGADO_USER = os.getenv("BENCH_LEGADO_USER", "BENCH_LEGADO")
    LEGADO_PASSWORD = os.getenv("BENCH_LEGADO_PASSWORD")

    BQ_TABELA_LEGADO = f"LEGADO_{NOME_TABELA}"
    # Mesma regra do BQRepository.ensure_table: '.' -> '_' e '#' removido
    BQ_TABELA_CDC = CHAVE_COLUMNS.replace(".", "_").replace("#", "")


def dsn_pdb():
    return f"{Bench.ORACLE_HOST}:{Bench.ORACLE_PORT}/{settings.ORACLE_SERVICE_NAME}"


def dsn_cdb():
    return f"{Bench.ORACLE_HOST}:{Bench.ORACLE_PORT}/{settings.ORACLE_DATABASE_NAME}"


def _connect(user, password, dsn, papel):
    import oracledb
    if not password:
        logger.error(f"Senha do usuário {user} ({papel}) não definida em benchmark/bench.env.")
        sys.exit(1)
    try:
        conn = oracledb.connect(user=user, password=password, dsn=dsn)
    except oracledb.Error as e:
        logger.error(f"Falha ao conectar no Oracle como {user} em {dsn} ({papel}): {e}")
        sys.exit(1)
    logger.success(f"Conectado no Oracle como {user} em {dsn} ({papel}).")
    return conn


def conectar_monitor():
    # CDB root: enxerga as sessões/cursores de todos os containers (Debezium roda no root, legado no PDB)
    return _connect(settings.ORACLE_USER, settings.ORACLE_PASSWORD, dsn_cdb(), "coleta de métricas")


def _exigir_tabela():
    if not (Bench.SCHEMA_ORACLE and Bench.NOME_TABELA):
        logger.error("Informe a tabela como SCHEMA.TABELA (--tabela ou BENCH_TABELA_ORACLE em benchmark/bench.env).")
        sys.exit(1)


def conectar_leitura():
    # PDB: leitura da tabela de origem para fidelidade (C##CDCUSER tem SELECT ANY TABLE)
    _exigir_tabela()
    return _connect(settings.ORACLE_USER, settings.ORACLE_PASSWORD, dsn_pdb(), "leitura")


def conectar_dml():
    _exigir_tabela()
    return _connect(Bench.DML_USER, Bench.DML_PASSWORD, dsn_pdb(), "carga de alterações")


def bq_client():
    from google.cloud import bigquery
    client = bigquery.Client(project=settings.GCP_PROJECT_ID or None)
    logger.success(f"Cliente BigQuery inicializado: projeto={client.project}, dataset={settings.BIGQUERY_DATASET}")
    return client


def bq_table_id(client, nome):
    return f"{client.project}.{settings.BIGQUERY_DATASET}.{nome}"


def bq_query(client, sql, params=None):
    # Label bench=monitor exclui a consulta do cálculo de custo
    from google.cloud import bigquery
    config = bigquery.QueryJobConfig(
        labels={"bench": "monitor"},
        use_query_cache=False,
        query_parameters=params or [],
    )
    return list(client.query(sql, job_config=config).result())


def agora():
    return datetime.now(timezone.utc)


def iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def append_csv(nome, linhas):
    """Acrescenta linhas em resultados/<nome>.csv, prefixadas com a tabela medida; cria o cabeçalho se preciso."""
    if isinstance(linhas, dict):
        linhas = [linhas]
    if not linhas:
        return
    linhas = [{"tabela": Bench.TABELA_ORACLE, **l} for l in linhas]
    caminho = RESULTADOS_DIR / f"{nome}.csv"
    novo = not caminho.exists()
    campos = list(linhas[0].keys())
    with open(caminho, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=campos, delimiter=";")
        if novo:
            writer.writeheader()
        writer.writerows(linhas)
    logger.info(f"{len(linhas)} linha(s) gravada(s) em {caminho.relative_to(BASE_DIR)}")


def ler_csv(nome):
    caminho = RESULTADOS_DIR / f"{nome}.csv"
    if not caminho.exists():
        return []
    with open(caminho, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f, delimiter=";"))


def salvar_json(nome, dados):
    caminho = RESULTADOS_DIR / f"{nome}.json"
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with open(caminho, "w", encoding="utf-8") as f:
        json.dump(dados, f, ensure_ascii=False, indent=2, default=str)
    return caminho


def ler_json(nome):
    caminho = RESULTADOS_DIR / f"{nome}.json"
    if not caminho.exists():
        return None
    with open(caminho, encoding="utf-8") as f:
        return json.load(f)


def janela(cenario, rep):
    """Retorna (inicio, fim) do cenário/repetição a partir de resultados/marcadores.csv."""
    inicio = fim = None
    for linha in ler_csv("marcadores"):
        if linha["tabela"] == Bench.TABELA_ORACLE and linha["cenario"] == cenario and linha["rep"] == str(rep):
            ts = datetime.fromisoformat(linha["ts_utc"])
            if linha["rotulo"] == "inicio":
                inicio = ts
            elif linha["rotulo"] == "fim":
                fim = ts
    return inicio, fim


def colunas_tabela():
    """Colunas e PK do columns.json: mesma fonte do CDC, para as duas abordagens replicarem as mesmas colunas."""
    with open(settings.COLUMNS_CONFIG_PATH, encoding="utf-8") as f:
        config = json.load(f)
    meta = config.get(Bench.CHAVE_COLUMNS)
    if not meta:
        logger.error(f"Tabela '{Bench.CHAVE_COLUMNS}' não está configurada em config/columns.json.")
        sys.exit(1)
    return list(meta["columns"].keys()), list(meta["primary_key"])


def nome_resultado(prefixo, cenario, rep):
    """Nome de arquivo de resultado por tabela/cenário/repetição (ex: dml/PCMOV_B_1)."""
    return f"{prefixo}/{Bench.NOME_TABELA}_{cenario}_{rep}"
