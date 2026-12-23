"""
Gera a entrada de uma tabela no config/columns.json a partir do dicionário do Oracle (nomes exatos, tipos e
chave primária, ou única se não houver PK). --colunas-arquivo restringe às colunas que o legado extrai.

Uso: python benchmark/gerar_columns.py --tabela SCHEMA.TABELA [--colunas-arquivo colunas.txt] [--gravar]
"""
import argparse
import json

from common import TAG, Bench, conectar_leitura, logger, settings

# Ignorados: o Debezium só emite LOBs com lob.enabled=true; assim legado e CDC replicam as mesmas colunas
LOBS = ("CLOB", "NCLOB", "BLOB", "LONG", "LONG RAW")


def tipo_oracle(data_type, precision, scale, char_length):
    if data_type == "NUMBER":
        if precision is None:
            return "NUMBER" if scale in (None, 0) else f"NUMBER(*,{scale})"
        return f"NUMBER({precision},{scale or 0})"
    if data_type in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR"):
        return f"{data_type}({char_length})"
    return data_type


def main():
    p = argparse.ArgumentParser(description="Gera a entrada da tabela no config/columns.json a partir do Oracle.")
    p.add_argument("--gravar", action="store_true", help="Grava no columns.json e adiciona no tables.json")
    p.add_argument("--colunas-arquivo", help="Arquivo com as colunas a usar (uma por linha; numeração opcional)")
    args = p.parse_args()
    filtro = None
    if args.colunas_arquivo:
        with open(args.colunas_arquivo, encoding="utf-8") as f:
            filtro = [l.split()[-1].strip().upper() for l in f if l.strip()]
        logger.info(f"{len(filtro)} colunas lidas de {args.colunas_arquivo}.")

    conn = conectar_leitura()
    cur = conn.cursor()
    cur.execute(f"""SELECT /* {TAG} */ column_name, data_type, data_precision, data_scale, char_length
                    FROM all_tab_columns WHERE owner = :1 AND table_name = :2 ORDER BY column_id""",
                (Bench.SCHEMA_ORACLE, Bench.NOME_TABELA))
    colunas, ignoradas = {}, []
    for nome, tipo, prec, esc, tam in cur:
        if tipo in LOBS:
            ignoradas.append(f"{nome} ({tipo})")
            continue
        colunas[nome] = tipo_oracle(tipo, prec, esc, tam)
    cur.execute(f"""SELECT /* {TAG} */ c.constraint_type, cc.column_name FROM all_constraints c
                    JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name
                    WHERE c.owner = :1 AND c.table_name = :2 AND c.constraint_type IN ('P', 'U')
                    ORDER BY DECODE(c.constraint_type, 'P', 0, 1), c.constraint_name, cc.position""",
                (Bench.SCHEMA_ORACLE, Bench.NOME_TABELA))
    pk, tipo_pk = [], None
    for tipo, col in cur:
        if tipo_pk and tipo != tipo_pk:
            break
        tipo_pk = tipo
        pk.append(col)
    conn.close()
    if filtro:
        inexistentes = [c for c in filtro if c not in colunas]
        if inexistentes:
            logger.error(f"Colunas da lista que não existem em {Bench.TABELA_ORACLE}: {inexistentes}")
            return
        faltando_pk = [c for c in pk if c not in filtro]
        if faltando_pk:
            logger.warning(f"Chave {faltando_pk} não estava na lista e foi incluída (o MERGE do CDC precisa dela).")
        manter = filtro + faltando_pk
        colunas = {c: t for c, t in colunas.items() if c in manter}
    if not colunas:
        logger.error(f"Tabela {Bench.TABELA_ORACLE} não encontrada ou sem colunas visíveis.")
        return
    if not pk:
        logger.error(f"{Bench.TABELA_ORACLE} não tem chave primária nem única: defina primary_key manualmente.")
        return

    entrada = {"primary_key": pk, "columns": colunas}
    logger.success(f"{Bench.CHAVE_COLUMNS}: {len(colunas)} colunas, chave {pk} "
                   f"({'primária' if tipo_pk == 'P' else 'única'}). LOBs ignorados: {ignoradas or 'nenhum'}")
    if not args.gravar:
        print(json.dumps({Bench.CHAVE_COLUMNS: entrada}, ensure_ascii=False, indent=2))
        return

    with open(settings.COLUMNS_CONFIG_PATH, encoding="utf-8") as f:
        config = json.load(f)
    config[Bench.CHAVE_COLUMNS] = entrada
    with open(settings.COLUMNS_CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(config, f, ensure_ascii=False, indent=2)
        f.write("\n")
    with open(settings.TABLES_CONFIG_PATH, encoding="utf-8") as f:
        tabelas = json.load(f)
    if Bench.CHAVE_COLUMNS not in tabelas["tables"]:
        tabelas["tables"].append(Bench.CHAVE_COLUMNS)
        with open(settings.TABLES_CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(tabelas, f, ensure_ascii=False, indent=2)
            f.write("\n")
    logger.success(f"config/columns.json e config/tables.json atualizados com {Bench.CHAVE_COLUMNS}. "
                   f"Rode 'python main.py reset_connector' para o Debezium capturar a tabela.")


if __name__ == "__main__":
    main()
