# CDC Oracle → BigQuery

Replicação quase em tempo real de tabelas Oracle para o BigQuery com Change Data Capture.

```
Oracle (LogMiner) → Debezium Connect → Kafka (tópico por tabela) → consumer Python → BigQuery (MERGE)
```

- O consumer lê em lotes, deduplica por chave primária (último evento vence), carrega o lote numa tabela
  temporária e faz `MERGE` na tabela final.
- O offset do Kafka só é confirmado após o `MERGE` (at-least-once + MERGE idempotente).

## Estrutura

| Caminho | Conteúdo |
|---|---|
| `main.py` | CLI: `connector`, `reset_connector`, `consumer`, `test_append` |
| `debezium/` | Criação/atualização/reset do conector via REST do Kafka Connect |
| `kafka/` | Loop de consumo e commit de offsets |
| `processing/` | Parse dos eventos, validação e deduplicação |
| `transform/` | Mapeamento de tipos Oracle → BigQuery e conversão de datas |
| `bigquery/` | Gravação (MERGE) e modo de teste por append |
| `utils/` | Configuração (`.env`), logger e nomes de tópicos |
| `config/` | Tabelas monitoradas e colunas/PK (ver `*.example.json`) |
| `infra/` | Docker Compose, Dockerfile do consumer e SQL de preparação do Oracle |
| `benchmark/` | Scripts de comparação CDC × ETL Full Load (carga, latência, fidelidade, custo) |

## Configuração

```bash
cp .env.example .env                                         # conexões Oracle, Kafka, Debezium e BigQuery
cp bigquery_credential.example.json bigquery_credential.json # chave da conta de serviço do GCP
cp config/tables.example.json config/tables.json
cp config/columns.example.json config/columns.json
```

No Oracle, execute `infra/oracle_setup.example.sql` (usuário do LogMiner e supplemental logging).

## Execução

```bash
docker compose -f infra/docker/db_oracle.yml up -d   # opcional: Oracle 23 Free local
docker compose -f infra/docker/debezium.yml up -d    # Zookeeper, Kafka, Kafdrop, Debezium, consumer

pip install -r requirements.txt
python main.py connector         # cria/atualiza o conector
python main.py consumer          # consome o Kafka e grava no BigQuery
python main.py reset_connector   # recria o conector sem offsets (refaz o snapshot)
```

## Benchmark

O benchmark compara o pipeline com um ETL Full Load (TRUNCATE + INSERT) externo ao repositório.

```bash
python -m venv .venv-bench && .venv-bench/bin/pip install -r benchmark/requirements.txt
cp benchmark/bench.env.example benchmark/bench.env
BENCH_TABELAS="SCHEMA.TABELA" bash benchmark/rodar_completo.sh 1 5
```

Os resultados são gravados em `benchmark/resultados/` (CSV) e os logs em `benchmark/logs/`.
