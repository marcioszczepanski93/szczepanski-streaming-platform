# 0011 — dbt-duckdb como motor de leitura do gold Iceberg

- Status: aceito
- Data: 2026-08-01

## Contexto

A Fase 2 do roadmap (`.claude/specs/README.md`) inclui "dbt sobre o gold": transformar as
tabelas gold (Iceberg, catalogo `local` tipo `hadoop`, warehouse em `s3a://lakehouse` no
MinIO — ver ADR 0004) em marts analiticos via dbt. Nenhum motor SQL fica de pe hoje para
servir essas leituras: o cluster Spark standalone deste repo nao expoe um endpoint SQL
(sem Thrift server nem Spark Connect configurado), e nao ha Trino nem nenhum outro motor
de query no `docker-compose.yml`.

dbt precisa de um adapter que fale com um motor de query. As opcoes realistas para ler
Iceberg localmente sem depender de um provedor cloud (Athena, Databricks, BigQuery, todos
descartados por ADR 0004 — "sem lock-in") sao Trino (`dbt-trino`) e DuckDB
(`dbt-duckdb`, via extensao `iceberg`).

## Decisao

Usar **dbt-duckdb** com a extensao `iceberg` do DuckDB para ler as tabelas gold.

- Nenhum servico novo no `docker-compose.yml`: DuckDB roda embutido no processo do dbt,
  arquivo local (ou `:memory:`), sem coordinator/worker JVM adicional.
- Leitura direta do S3 (MinIO) via `httpfs` + extensao `iceberg`, apontando pro mesmo
  warehouse (`s3a://lakehouse/warehouse`, credenciais MinIO ja usadas pelo Spark).
- Catalogo `hadoop` (baseado em listagem de diretorio, sem servico de catalogo separado)
  e compativel com DuckDB via leitura direta do caminho da tabela (`iceberg_scan` por
  path), sem exigir um catalogo REST — a spec 0007 detalha o mapeamento tabela -> path.

## Alternativas consideradas

- **dbt-trino:** adapter mais "de mercado" para lakehouse, reaproveitaria o catalogo
  `hadoop` sem workaround de path (Trino tem catalogo Iceberg nativo). Rejeitado por ora:
  exige subir um coordinator Trino (JVM adicional, maior tempo de boot e memoria no
  ambiente local, que ja roda Kafka+Spark(3 nos)+MinIO+Postgres) so para servir queries
  analiticas ocasionais do dbt — desproporcional ao volume de dados do MVP. Reconsiderar
  se o volume ou a frequencia das queries analiticas crescerem a ponto de DuckDB local
  nao aguentar.
- **dbt-spark (via Thrift server ou Spark Connect):** reaproveitaria o cluster Spark ja
  em pe, mas exigiria configurar e manter um servidor SQL adicional sobre esse cluster
  (Thrift server nao configurado hoje; Spark Connect e mais novo e com suporte dbt menos
  maduro). Rejeitado por complexidade operacional maior que o ganho de reuso.
- **Provedor gerenciado (Athena/BigQuery/Databricks SQL):** contraria ADR 0004
  ("sem lock-in", projeto roda 100% local/open-source). Descartado.

## Consequencias

- (+) Zero servico novo, zero custo de boot adicional no `docker compose up` — dbt roda
  isolado, sob demanda.
- (+) DuckDB e rapido para workloads analiticos de leitura em volumes pequenos/medios,
  adequado ao estagio atual do projeto (MVP, dataset de portfolio).
- (-) Suporte do DuckDB a catalogo Iceberg tipo `hadoop` e mais recente/menos maduro que
  catalogo REST — leitura por path explicito em vez de descoberta automatica via
  catalogo, documentado na spec 0007 para nao se perder na implementacao.
- (-) DuckDB roda single-node: nao escala para volumes muito maiores que o MVP atual. Se
  isso se tornar um problema, e o gatilho para reabrir esta decisao e migrar para Trino
  (alternativa ja avaliada acima, nao descartada por motivo tecnico).
