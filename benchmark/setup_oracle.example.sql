-- Preparação do Oracle para o benchmark (executar uma vez, como SYSDBA):
--   docker exec -i oracle-db sqlplus -s / as sysdba < benchmark/setup_oracle.sql
-- Copie para setup_oracle.sql e troque <senha>, <PDB>, <SCHEMA> e <TABELA>.
ALTER SESSION SET CONTAINER = <PDB>;

-- Usuário exclusivo do ETL legado: separa o consumo dele do Debezium nas views V$
CREATE USER BENCH_LEGADO IDENTIFIED BY "<senha>";
GRANT CREATE SESSION TO BENCH_LEGADO;
GRANT SELECT ON <SCHEMA>.<TABELA> TO BENCH_LEGADO;

-- Supplemental logging exigido pelo CDC (ORA-32588 = já existe, pode ignorar)
ALTER TABLE <SCHEMA>.<TABELA> ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

SELECT username FROM dba_users WHERE username IN ('BENCH_LEGADO', '<SCHEMA>');
SELECT COUNT(*) AS linhas FROM <SCHEMA>.<TABELA>;

ALTER SESSION SET CONTAINER = CDB$ROOT;
SELECT log_mode FROM v$database;
-- Permite ao usuário do CDC (no CDB root) ver nas views V$ as sessões e cursores do PDB
ALTER USER C##CDCUSER SET CONTAINER_DATA = ALL CONTAINER = CURRENT;
EXIT;
