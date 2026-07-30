# Plan — 0006-postgres-sink

## Decisoes de design

- **`upsert_many` em vez de insert-por-linha** (`application/ports.py`): um INSERT
  multi-linha por micro-batch, com dedup interno por chave — evita N round-trips ao
  Postgres por batch.
- **`spark.sql.catalog.local.cache-enabled` como parametro** de
  `_build_spark_session(cache_enabled: bool = True)`, nao mais `false` fixo global —
  necessario para o teste de integracao que le logo apos escrever na mesma
  `SparkSession` — ver nota original em [[0002-pipeline-bronze]] (onde o
  `cache-enabled=false` foi introduzido fixo, antes de virar parametro aqui).
- **Migration Alembic** para o schema de `vessel_current_state` e `dark_ship_alerts`
  — nunca DDL manual.

## Arquivos (nao commitados)

- `adapters/postgres_sink.py` — UPSERT idempotente via `upsert_many`.
- `alembic/` (untracked) — migration do schema.
- `.env.example` — `DETECTION_CHECKPOINT_LOCATION`, `STATE_SINK_CHECKPOINT_LOCATION`.
- `tests/composition/test_postgres_sink.py`, `tests/composition/test_spark_session_config.py`.

## Ordem de execucao

1. Migration Alembic para `vessel_current_state` + `dark_ship_alerts`.
2. `adapters/postgres_sink.py` (`upsert_many`) + testes.
3. Cablear como sink do pipeline de deteccao (spec 0005) e do enriquecimento silver
   (estado corrente).
4. Teste de integracao (idempotencia: replay nao duplica).
5. Definition of Done completa.
6. Commitar junto de spec 0005 (mesmo working tree sujo).

## Verificacao

- `uv run pytest tests/composition/test_postgres_sink.py -q`.
- `uv run mypy --strict .` / `uv run ruff check .` / `ruff format .` — sem erro.
- `uv run alembic upgrade head` contra o Postgres local.
- Replay do mesmo intervalo de dados nao duplica linha em `dark_ship_alerts`.
