# Slice 1 — Catálogo Iceberg + camada bronze

## Contexto

`composition/pipeline.py` é hoje um stub (`NotImplementedError`). O maior bloco pendente
do MVP é o pipeline Spark (spec.md seção 6: bronze → silver → gold + stateful
`transformWithState` para navio-no-escuro). Combinado com o usuário: construir em fatias
pequenas, testando cada uma antes de seguir. Esta é a fatia 1 — **só bronze**: Kafka
`ais.raw` → tabela Iceberg bronze, com schema enforcement por tipo de mensagem AIS e
dead-letter para payload malformado (contrato exato de spec.md §6). Silver, gold e a
detecção stateful ficam para fatias seguintes.

Hoje não existe nenhum catálogo Iceberg configurado no repo (nem no `docker-compose.yml`,
nem env vars de catálogo) — esta fatia estabelece isso pela primeira vez.

## Decisões de design

- **Catálogo Iceberg tipo `hadoop`** apontando para `s3a://lakehouse/warehouse` (MinIO),
  via `spark.sql.catalog.local.*` configurado programaticamente em `pipeline.py` a partir
  de env vars — sem serviço de catálogo adicional (Hive/REST), consistente com MVP de
  um projeto de portfólio.
- **Jars via `spark.jars.packages`** (Iceberg + hadoop-aws), não imagem Spark customizada
  — menos manutenção. Volume `spark-ivy-cache` compartilhado entre master/workers evita
  re-download a cada `spark-submit`.
- **Bucket MinIO criado por init container** `minio/mc` (`mc mb`) no `docker-compose.yml`
  — hoje nada cria o bucket `lakehouse`.
- **Parsing puro em `application/bronze_codec.py`**, espelhando o idioma já usado em
  `application/aisstream_codec.py`: recebe o JSON do *wire Kafka* (produzido por
  `adapters/kafka_publisher.py` via `dataclasses.asdict` + campo `"kind"`), reconstrói os
  value objects de domínio, embrulha num DTO `BronzeRecord` (não é objeto de domínio —
  é forma de armazenamento). `BronzeParseError` própria. Zero import de pyspark — testável
  sem cluster, igual ao resto do projeto (ADR 0009).
- **Spark só em `composition/pipeline.py`**: `foreachBatch` (não UDF) faz uma única
  leitura do micro-batch e escreve nas duas tabelas Iceberg (bronze válido vs
  dead-letter), chamando `bronze_codec.parse_kafka_value` linha a linha. `foreachBatch`
  evitado UDF-com-campo-de-erro porque roteamento para dois sinks é natural em
  `foreachBatch` e evita ler o tópico duas vezes.
- **DDL do Iceberg**: `CREATE TABLE IF NOT EXISTS ... USING iceberg` direto em
  `pipeline.py` (`_ensure_bronze_tables`), sem módulo adapter novo — não há cliente de
  infra para encapsular atrás de Protocol aqui (sem abstração especulativa, ADR 0009).

### Schema das tabelas Iceberg

`local.bronze.ais_raw` (partições: `ingestion_date`, `kind`):
`kind`, `mmsi` (long), `event_timestamp`, `payload` (string JSON — não decomposto em
colunas tipadas; isso é trabalho da silver), `kafka_partition`, `kafka_offset`,
`kafka_timestamp`, `ingestion_date`.

`local.bronze.ais_dead_letter` (partição: `ingestion_date`):
`reason`, `raw_value` (binary), `kafka_key`, `kafka_partition`, `kafka_offset`,
`kafka_timestamp`, `ingestion_date`.

## Arquivos

**Criar:**
- `src/streaming_platform/application/bronze_codec.py` — `BronzeRecord`, `BronzeParseError`,
  `parse_kafka_value(raw_bytes: bytes)`, `parse_bronze_record(raw: Mapping)`.
- `tests/application/test_bronze_codec.py` — casos: PositionReport válido, VesselIdentity
  válido, JSON inválido, `kind` desconhecido, campo obrigatório ausente. Reusar
  `kafka_publisher._serialize_position`/`_serialize_identity` para gerar os payloads de
  teste (mantém os dois módulos pinados ao mesmo contrato).
- `tests/composition/test_pipeline.py` — testa a função pura de dispatch/classificação
  (linha → válida ou dead-letter) isolada de `SparkSession`, se for possível extrair sem
  Spark.
- `tests/composition/test_pipeline_integration.py` — marcado `@pytest.mark.integration`:
  sobe contra o stack real (Kafka+Spark+MinIO), publica mensagem válida + malformada,
  roda `pipeline.main()` com trigger finito (`availableNow=True` em vez de contínuo),
  confere contagem/conteúdo nas duas tabelas Iceberg.

**Modificar:**
- `src/streaming_platform/composition/pipeline.py` — substituir stub por:
  `_build_spark_session()` (config Iceberg/S3A a partir de env), `_ensure_bronze_tables()`,
  `_process_bronze_batch()`, `main()` (readStream Kafka → foreachBatch → writeStream com
  checkpoint).
- `docker-compose.yml` — volume `spark-ivy-cache`; serviço `mc-init` (minio/mc, `mc mb`);
  `spark.jars.packages` (Iceberg + hadoop-aws) e env MinIO passados a spark-master/workers.
- `.env.example` — adicionar `ICEBERG_CATALOG_NAME=local`, `ICEBERG_CATALOG_TYPE=hadoop`,
  `BRONZE_TABLE=local.bronze.ais_raw`, `BRONZE_DEAD_LETTER_TABLE=local.bronze.ais_dead_letter`,
  `SPARK_CHECKPOINT_LOCATION=s3a://lakehouse/checkpoints/bronze`.
Nenhuma mudança no contrato do `import-linter`: `bronze_codec.py` fica em `application/`
e só importa `domain.ais`; `pipeline.py` fica em `composition/` e pode importar pyspark
livremente (já permitido pela regra de camadas).

## Ordem de execução

1. `docker-compose.yml` + `.env.example` — subir `docker compose up -d` e confirmar bucket
   MinIO criado e cluster Spark de pé.
2. `application/bronze_codec.py` + testes unitários — validar sem tocar Spark.
3. `pipeline.py`: `_build_spark_session` + `_ensure_bronze_tables` — validar manualmente
   (spark-submit/REPL) que as tabelas Iceberg são criadas contra o MinIO real.
4. `_process_bronze_batch` + `main()` completo.
5. Teste de integração ponta a ponta.
6. Rodar a Definition of Done completa (ruff, mypy --strict, pytest, lint-imports).

## Notas de ambiente descobertas durante a implementação

- **Java 17 obrigatório** (não o JDK mais recente do host): Hadoop 3.4.x não é
  compatível com Java 26 (API `Subject.getSubject` removida).
- `spark.jars.packages` fixa `hadoop-aws:3.4.1` (não `3.4.0`) para casar com
  `hadoop-client-api`/`hadoop-client-runtime:3.4.1` puxados transitivamente por
  `spark-sql-kafka-0-10`; versões divergentes quebram a leitura vetorizada do
  Parquet (`NoSuchMethodError` em `VectoredReadUtils`).
- `iceberg-spark-runtime-4.0_2.13` fixado em `1.10.2` (a versão `1.9.1` do design
  original não existe no Maven Central para o build Scala 2.13/Spark 4.0).
- `spark.sql.catalog.local.cache-enabled=false`: sem isso, uma leitura logo após
  escrita na mesma `SparkSession` pode ver o `Table` do catálogo Iceberg cacheado
  antes do commit (reproduzido no teste de integração, que lê a tabela
  imediatamente depois do `foreachBatch` escrever nela). Virou parâmetro
  configurável em [[0006-postgres-sink]] (`cache_enabled: bool = True` por
  padrão em produção).

## Verificação

- `uv run pytest tests/application/test_bronze_codec.py -q` — verde, sem infra.
- `uv run mypy --strict .` e `uv run ruff check .` / `ruff format .` — sem erro.
- `uv run lint-imports` — regra hexagonal intacta.
- `docker compose up -d kafka minio postgres spark-master spark-worker-1 spark-worker-2
  mc-init` — stack sobe, bucket existe.
- Rodar `uv run python -m streaming_platform.composition.pipeline` contra o stack local,
  publicar manualmente uma mensagem válida e uma malformada no tópico `ais.raw`, e
  confirmar via `spark.sql("SELECT * FROM local.bronze.ais_raw")` /
  `local.bronze.ais_dead_letter` que cada uma foi para a tabela certa.
- Teste de integração `test_pipeline_integration.py` verde (`pytest -m integration`).
