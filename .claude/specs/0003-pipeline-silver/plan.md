# Slice 2 — Camada silver (dedup + watermark + enriquecimento estatico)

## Contexto

Fatia 1 entregou o bronze: `ais.raw` -> `local.bronze.ais_raw` / `ais_dead_letter`, sem
decompor o payload em colunas tipadas. Esta e a fatia 2 — **so silver** (spec.md §6):
dedup de mensagens repetidas, watermark para dado atrasado, e enriquecimento da posicao
com a identidade estatica mais recente conhecida por MMSI (ADR 0007), reaproveitando a
mesma primitiva stateful (`transformWithState`) que a deteccao de navio no escuro vai usar
depois (ADR 0005). Gold e a deteccao stateful ficam para fatias seguintes.

Combinado com o usuario: manter o padrao de fatias pequenas, testando cada uma antes de
seguir, igual fizemos no bronze.

## Decisoes de design

- **Fonte do silver e o bronze Iceberg, nao o Kafka de novo.** `local.bronze.ais_raw` e
  lido como *streaming source* (`spark.readStream.format("iceberg")`) — decompõe o
  pipeline em estagios independentes (Kappa/medallion), cada um com seu proprio
  checkpoint, sem duplicar a leitura do Kafka nem reimplementar o schema enforcement que
  o bronze ja fez.
- **Watermark e dedup usam `kafka_timestamp`, nao `event_timestamp`.** `event_timestamp`
  e `NULL` para `VesselIdentity` (mensagem sem timestamp proprio — ver `bronze_codec.py`),
  entao nao serve como coluna de watermark para as duas kinds. `kafka_timestamp` (tempo de
  ingestao no bronze) e nao-nulo em toda linha e monotonico o suficiente para o proposito
  de "descartar repeticao/atraso excessivo" que o dedup precisa. `dropDuplicatesWithinWatermark`
  sobre `(kind, mmsi, payload)` com watermark em `kafka_timestamp`.
- **Enriquecimento via `transformWithState` unico, agrupado por `mmsi`, recebendo as duas
  kinds no mesmo stream.** Nao ha join stream-stream nem tabela broadcast (ADR 0007
  rejeita ambos). O estado guardado pelo processador e so `identity: VesselIdentity | None`
  por MMSI (com TTL) — nao precisa guardar o ultimo `PositionReport`, porque cada posicao e
  emitida no proprio evento que a recebe, nunca reconstituida depois.
- **Transicao de estado pura em `domain/enrichment.py`.** `enrich_position(identity,
  report) -> VesselState` e uma funcao trivial e testavel sem Spark (ADR 0009): o
  `StatefulProcessor` em `pipeline.py` so le/escreve o estado e chama essa funcao — o
  "nucleo de decisao" fica fora do Spark.
- **Decodificacao do payload bronze reaproveita `bronze_codec.py`.** As funcoes hoje
  privadas `_parse_position_report`/`_parse_vessel_identity` (que devolvem
  `PositionReport`/`VesselIdentity` completos, nao so o `BronzeRecord` truncado) viram
  publicas e sao usadas tanto por `parse_bronze_record` (bronze) quanto pelo novo decoder
  do silver — evita duplicar a logica de parsing/validacao entre as duas camadas.
- **Silver como tabela Iceberg denormalizada `local.silver.vessel_position`**, uma linha
  por `PositionReport` processado, com os campos de identidade (nullable) embutidos —
  não um schema de "SCD" separado. Consumidores (gold, serving) leem uma tabela plana.
- **Estado do enriquecimento fica no `transformWithState`, nao em tabela separada.** TTL
  configuravel via env var (reaproveita o padrao de configuracao do bronze) para expurgar
  MMSIs inativos; alinhado a ADR 0007 (estado com TTL, nao snapshot externo).

### Schema da tabela Iceberg silver

`local.silver.vessel_position` (particoes: `ingestion_date`):
`mmsi` (long), `latitude`, `longitude`, `speed_over_ground`, `course_over_ground`
(nullable), `nav_status_code`, `is_underway` (bool), `event_timestamp`, `imo` (nullable),
`vessel_name` (nullable), `ship_type` (nullable), `has_identity` (bool),
`kafka_timestamp`, `ingestion_date`.

## Arquivos

**Criar:**
- `src/streaming_platform/domain/enrichment.py` — `enrich_position(identity:
  VesselIdentity | None, report: PositionReport) -> VesselState`. Reaproveita
  `domain.vessel.VesselState` ja existente.
- `tests/domain/test_enrichment.py` — casos: com identidade conhecida, sem identidade
  (`has_identity is False`), identidade trocada entre duas chamadas (estado do MMSI nao
  vaza para outro).
- `tests/application/test_bronze_codec.py` — adicionar casos cobrindo
  `parse_position_report`/`parse_vessel_identity` agora publicos (ja existe cobertura via
  `parse_bronze_record`; adicionar chamadas diretas).
- `tests/composition/test_pipeline_silver.py` — testa a funcao pura de decodificacao +
  transicao isolada de `SparkSession`, similar ao `_classify_kafka_row` do bronze.
- `tests/composition/test_pipeline_silver_integration.py` — marcado `@pytest.mark.integration`:
  publica bronze real (via pipeline bronze existente ou insert direto na tabela), roda o
  job silver com `availableNow=True`, confere que posicao sem identidade sai com
  `has_identity=false` e que, apos a estatica chegar, a proxima posicao do mesmo MMSI sai
  enriquecida.

**Modificar:**
- `src/streaming_platform/application/bronze_codec.py` — renomear
  `_parse_position_report`/`_parse_vessel_identity` para publicas (`parse_position_report`,
  `parse_vessel_identity`), mantendo os wrappers existentes (`parse_bronze_record`) usando-as
  internamente. Sem mudanca de contrato do `import-linter`.
- `src/streaming_platform/composition/pipeline.py` — adicionar `_ensure_silver_table`,
  `_build_silver_query` (readStream Iceberg -> dropDuplicatesWithinWatermark ->
  `groupByKey(mmsi).transformWithState(...)` -> writeStream para
  `local.silver.vessel_position`), registrar o `StatefulProcessor` (chama
  `domain.enrichment.enrich_position`), e rodar bronze+silver no mesmo `main()` via
  `spark.streams.awaitAnyTermination()`.
- `.env.example` — adicionar `SILVER_TABLE=local.silver.vessel_position`,
  `SILVER_CHECKPOINT_LOCATION=s3a://lakehouse/checkpoints/silver`,
  `SILVER_IDENTITY_STATE_TTL_MINUTES` (TTL do estado de identidade).
## Ordem de execucao

1. `bronze_codec.py`: expor `parse_position_report`/`parse_vessel_identity` + testes —
   validar sem Spark.
2. `domain/enrichment.py` + testes — validar sem Spark.
3. `pipeline.py`: `_ensure_silver_table` — validar manualmente contra o MinIO real.
4. `_build_silver_query` com o `StatefulProcessor` completo.
5. Cablear no `main()` (bronze + silver rodando juntos) — validar TTL e watermark com
   trigger `availableNow=True` manual antes do teste de integracao.
6. Teste de integracao ponta a ponta (posicao antes e depois da estatica do mesmo MMSI).
7. Definition of Done completa (ruff, mypy --strict, pytest, lint-imports).

## Notas de ambiente descobertas durante a implementacao

- `transformWithStateInPandas` exigiu tres dependencias novas via `uv add`:
  `pandas`, `pyarrow`, `protobuf`/`grpcio` — a API arbitraria de estado do Spark 4
  troca dados com a JVM via pandas/Arrow e state messages em protobuf/gRPC, nao
  tem como evitar. Tambem exige
  `spark.sql.streaming.stateStore.providerClass=...RocksDBStateStoreProvider`
  (o provider default em memoria nao suporta a API v2 de estado usada por
  `transformWithStateInPandas`).
- `local.bronze.ais_raw` como streaming source usa
  `.option("stream-from-timestamp", "0")` para processar o historico completo da
  tabela na primeira execucao (equivalente a `startingOffsets=earliest` do
  bronze); sem essa opcao o Iceberg comeca a ler so a partir do snapshot corrente
  no momento em que a query inicia. [[0004-pipeline-gold]] usa a mesma opcao
  lendo o silver.

## Verificacao

- `uv run pytest tests/domain/test_enrichment.py tests/application/test_bronze_codec.py -q`
  — verde, sem infra.
- `uv run mypy --strict .` / `uv run ruff check .` / `ruff format .` — sem erro.
- `uv run lint-imports` — regra hexagonal intacta.
- `uv run python -m streaming_platform.composition.pipeline` contra o stack local: publicar
  posicao (sem estatica ainda) + depois a estatica do mesmo MMSI + outra posicao; conferir
  via `spark.sql("SELECT * FROM local.silver.vessel_position")` que a primeira linha tem
  `has_identity=false` e a segunda `has_identity=true` com os campos preenchidos.
- Teste de integracao `test_pipeline_silver_integration.py` verde (`pytest -m integration`).
