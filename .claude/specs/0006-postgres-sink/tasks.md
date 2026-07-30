# Tasks — 0006-postgres-sink

- [x] Migration Alembic (`alembic/`, untracked)
- [x] `adapters/postgres_sink.py` (`upsert_many`) + testes
- [x] Fix de performance: `upsert_many` substitui insert-por-linha;
      `cache_enabled` parametrizado em `_build_spark_session`
- [x] `tests/composition/test_postgres_sink.py`, `test_spark_session_config.py`
- [ ] Rodar Definition of Done completa apos consolidar com spec 0005
- [ ] **Commitar** (bloqueador: trabalho local desde 2026-07-19, nao commitado)
- [ ] Marcar status `concluido` no índice de specs apos commit
