# Tasks — 0006-postgres-sink

- [x] Migration Alembic (`alembic/`, untracked)
- [x] `adapters/postgres_sink.py` (`upsert_many`) + testes
- [x] Fix de performance: `upsert_many` substitui insert-por-linha;
      `cache_enabled` parametrizado em `_build_spark_session`
- [x] `tests/composition/test_postgres_sink.py`, `test_spark_session_config.py`
- [x] Rodar Definition of Done completa apos consolidar com spec 0005 (ruff, format,
      mypy --strict, lint-imports, pytest -m "not integration": todos verdes em
      2026-07-27; testes de integracao nao rodados nesta verificacao — exigem stack
      docker de pe)
- [x] **Commitar** (`5b836a7`, 2026-07-27)
- [x] `test_postgres_sink.py` (integration) — 3/3 passaram em 2026-07-30
- [ ] Marcar status `concluido` no índice de specs apos rodar o integration test do
      pipeline completo (deprioritizado, ver [[0005-dark-ship-detection]])
