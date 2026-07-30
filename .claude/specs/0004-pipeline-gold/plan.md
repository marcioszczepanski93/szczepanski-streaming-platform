# Slice 3 — Camada gold (densidade de trafego + velocidade media por zona)

## Contexto

Fatias 1 e 2 entregaram bronze (schema enforcement + dead-letter) e silver (dedup +
watermark + enriquecimento estatico via `transformWithStateInPandas`). Esta e a fatia 3
— **gold** (spec.md §6): agregacoes por janela de event-time sobre o silver. Combinado
com o usuario: aproveitar que nao ha pressa para fechar o MVP e construir toda a parte
estrutural do pipeline (bronze/silver/gold) antes do detector de navio no escuro e do
sink PostgreSQL.

"Aproximacoes de porto" (a terceira metrica citada em spec.md §6) fica **fora desta
fatia**: exige um dataset de portos brasileiros que o projeto nao tem hoje. Registrado
como pendencia futura (ver ADR 0010).

## Decisoes de design

- **Zona geografica = grade lat/lon arredondada** ([ADR 0010](../../../docs/adr/0010-zona-como-grade-geografica.md)),
  nao poligono real nem zona unica. `domain/zone.py::zone_for` e puro, testavel sem Spark.
- **Uma unica tabela/job gold** combinando as duas metricas (densidade + velocidade
  media), nao dois pipelines separados: ambas agregam por `(janela, zona)` a partir do
  mesmo stream silver, entao uma agregacao so (`groupBy(window(...), zone_lat, zone_lon)`)
  calcula `vessel_count` (contagem distinta de MMSI) e `avg_speed_over_ground` juntas.
  Menos checkpoints, menos duplicacao de leitura do silver.
- **Janela tumbling de `GOLD_WINDOW_MINUTES` (default 5) com watermark de
  `GOLD_WATERMARK_MINUTES` (default 10)** sobre `event_timestamp` do silver — mesma
  coluna de event-time que a silver ja preenche por linha (nao precisa de proxy como no
  watermark do silver, ADR 0007, ja que aqui todo evento e `PositionReport`).
  `outputMode="update"`: o Spark reemite o agregado da janela conforme mais dados chegam
  dentro do watermark.
- **Sink via `MERGE INTO` Iceberg (nao `append`)**: `outputMode="update"` reemite o mesmo
  `(window_start, window_end, zone_lat, zone_lon)` com contagem/media atualizadas a cada
  micro-batch; um `append` simples duplicaria linhas da mesma janela. `foreachBatch` cria
  uma view temporaria do batch e roda `MERGE INTO ... USING ... ON <chave> WHEN MATCHED
  UPDATE ... WHEN NOT MATCHED INSERT ...` — escrita idempotente por chave, o mesmo
  principio do ADR 0008 (ainda que o ADR fale do sink PostgreSQL, o mecanismo e o mesmo:
  upsert por chave determinada, nao acumulo).
- **`zone_for` exposta ao Spark via UDF fina em `composition/pipeline.py`**, nao
  reimplementada em SQL: a logica de arredondamento vive uma vez em `domain/zone.py`; o
  pipeline so embrulha (ADR 0009). Sem isso, a mesma regra existiria duplicada em Python
  puro e em `floor()`/SQL, podendo divergir.

### Schema da tabela Iceberg gold

`local.gold.traffic_metrics` (particoes: `ingestion_date`):
`window_start`, `window_end` (TIMESTAMP), `zone_latitude`, `zone_longitude` (DOUBLE),
`vessel_count` (BIGINT — MMSIs distintos na janela/zona), `avg_speed_over_ground`
(DOUBLE), `ingestion_date` (DATE, derivada de `window_start`).

Chave de upsert (`MERGE INTO`): `(window_start, window_end, zone_latitude,
zone_longitude)`.

## Arquivos

**Criar:**
- `src/streaming_platform/domain/zone.py` — `Zone` (value object: `latitude`,
  `longitude` — os cantos inferiores da celula), `zone_for(coordinate: Coordinate,
  grid_degrees: float) -> Zone`.
- `tests/domain/test_zone.py` — casos: coordenada positiva/negativa arredonda para a
  celula correta; duas coordenadas na mesma celula dao a mesma `Zone`; coordenada exata
  no limite da grade.
- `tests/composition/test_pipeline_gold.py` — testa a UDF de zona (chamando a funcao
  Python subjacente diretamente, sem `SparkSession`) e, se for possivel extrair, a
  montagem do `MERGE INTO` como string/parametros isolados de Spark.
- `tests/composition/test_pipeline_gold_integration.py` — marcado `@pytest.mark.integration`:
  publica duas posicoes do mesmo MMSI na mesma zona/janela com velocidades diferentes,
  roda o pipeline completo (`run_once=True`), confere `vessel_count=1` e
  `avg_speed_over_ground` igual a media das duas; publica uma atualizacao subsequente na
  mesma janela e confere que o `MERGE INTO` atualiza a linha em vez de duplicar.

**Modificar:**
- `src/streaming_platform/composition/pipeline.py` — `_ensure_gold_table`,
  `_build_gold_query` (readStream do silver Iceberg -> `withWatermark` ->
  `groupBy(window(...), zone_lat_udf, zone_lon_udf)` -> `foreachBatch` com `MERGE INTO`),
  cablear no `main()` junto de bronze+silver (`spark.streams.awaitAnyTermination()` ja
  cobre 3 queries sem mudanca de forma).
- `.env.example` — adicionar `GOLD_TABLE=local.gold.traffic_metrics`,
  `GOLD_CHECKPOINT_LOCATION=s3a://lakehouse/checkpoints/gold`,
  `GOLD_WINDOW_MINUTES=5`, `GOLD_WATERMARK_MINUTES=10`, `ZONE_GRID_DEGREES=0.1`.
## Ordem de execucao

1. `domain/zone.py` + testes — validar sem Spark.
2. `pipeline.py`: `_ensure_gold_table` — validar manualmente contra o MinIO real.
3. `_build_gold_query` com `groupBy(window(...), zona)` e `outputMode="update"`, sink
   ainda como `append` (temporario) so para validar que a agregacao roda.
4. Trocar o sink para `MERGE INTO` (upsert) e validar manualmente que uma janela
   atualizada nao duplica linha.
5. Cablear no `main()` (bronze + silver + gold rodando juntos).
6. Teste de integracao ponta a ponta (agregacao correta + upsert nao duplica).
7. Definition of Done completa (ruff, mypy --strict, pytest, lint-imports).

## Notas de ambiente descobertas durante a implementacao

- `F.countDistinct` nao e suportado em agregacao de streaming DataFrame
  (`AnalysisException: Distinct aggregations are not supported on streaming
  DataFrames/Datasets`) — trocado por `F.approx_count_distinct` (HyperLogLog),
  praticamente exato para a cardinalidade tipica de MMSIs por janela/zona.
  Descoberto so em teste de integracao real (mypy/testes unitarios nao pegam,
  pois a restricao e de planejamento de execucao do Spark, nao de tipos).
- O teste de integracao usa **zona geografica aleatoria por execucao**
  (deslocamento em multiplos da propria grade a partir de uma coordenada base),
  nao uma zona fixa: o gold agrega o silver inteiro a cada run
  (`stream-from-timestamp=0`), entao uma zona/janela fixa acumularia contagem de
  execucoes anteriores do mesmo teste.

## Verificacao

- `uv run pytest tests/domain/test_zone.py -q` — verde, sem infra.
- `uv run mypy --strict .` / `uv run ruff check .` / `ruff format .` — sem erro.
- `uv run lint-imports` — regra hexagonal intacta.
- `uv run python -m streaming_platform.composition.pipeline` contra o stack local:
  publicar 2 posicoes do mesmo MMSI na mesma janela/zona com velocidades diferentes,
  depois uma terceira; conferir via `spark.sql("SELECT * FROM local.gold.traffic_metrics")`
  que ha uma unica linha para a janela/zona com `vessel_count=1` e a media correta.
- Teste de integracao `test_pipeline_gold_integration.py` verde (`pytest -m integration`).
