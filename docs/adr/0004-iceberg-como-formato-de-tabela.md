# 0004 — Iceberg como formato de tabela do lakehouse

- Status: aceito
- Data: 2026-07-03

## Contexto

O lakehouse (medalhao bronze/silver/gold sobre MinIO, S3-compativel) precisa de um
formato de tabela transacional que de: escrita atomica em streaming (append de
micro-batch com garantia), evolucao de schema, time-travel para replay
([ADR 0003](0003-kappa-em-vez-de-lambda.md)) e compaction. As duas opcoes maduras sao
**Delta Lake** e **Apache Iceberg**; o design deixou a escolha em aberto ("ambos
defensaveis").

O criterio de desempate e o objetivo declarado do projeto: **aprender a stack que o
mercado corporativo padronizou**, sendo o portfolio a metrica de decisao.

## Decisao

Adotar **Apache Iceberg** como formato de tabela das camadas do lakehouse.

Fundamentacao:

- **Convergencia de mercado (2025-2026):** Iceberg tornou-se o formato aberto de fato —
  adotado por Snowflake (Polaris), AWS (S3 Tables), BigQuery, Confluent (Tableflow) e pela
  propria Databricks apos a aquisicao da Tabular. Aprender Iceberg maximiza a
  transferibilidade da skill para vagas.
- **Neutralidade de engine:** catalogo REST, hidden partitioning e leitura por multiplos
  engines (Spark, Trino, Flink) sem lock-in de vendor — coerente com a stack open-source
  self-hosted do ecossistema.
- **Streaming com Spark:** o Iceberg Spark runtime suporta o sink de Structured Streaming
  (append idempotente por epoch) e MERGE para upsert, cobrindo bronze append-only e as
  camadas com deduplicacao.

## Alternativas consideradas

- **Delta Lake:** integracao com Spark Structured Streaming historicamente a mais lisa e
  documentada, e sink idempotente por `txnAppId`/`txnVersion` muito direto. Rejeitado como
  formato principal por menor neutralidade de engine e por Iceberg ser hoje a aposta mais
  transferivel para o corporativo. O custo assumido e um setup de sink de streaming
  marginalmente mais trabalhoso em Iceberg — fricao que e, ela mesma, aprendizado
  relevante.
- **Hudi:** forte em upsert/CDC incremental, mas menor traccao de mercado para o objetivo
  de carreira e ecossistema Spark menos central. Rejeitado.
- **Parquet cru sem camada transacional:** sem atomicidade, sem time-travel, sem schema
  enforcement gerenciavel — inviabiliza replay confiavel e exactly-once. Rejeitado.

## Consequencias

- (+) Skill diretamente alinhada ao que o mercado padronizou; melhor argumento de
  sabatina sobre formatos de tabela.
- (+) Time-travel e snapshot expiration sustentam o replay do modelo Kappa e a manutencao
  via Airflow (expire snapshots, rewrite data files / compaction).
- (+) Sem lock-in: o gold pode ser lido por dbt/Trino sem reescrever o dado.
- (-) Sink de streaming e algumas integracoes exigem mais configuracao que Delta.
  Mitigado documentando o setup e isolando-o num adapter unico
  ([ADR 0009](0009-hexagonal-sobre-spark.md)).
- (-) Requer um catalogo Iceberg (REST catalog ou JDBC/Hadoop catalog) no compose — mais
  uma peca. Aceitavel; e parte do aprendizado de governanca de tabela.
