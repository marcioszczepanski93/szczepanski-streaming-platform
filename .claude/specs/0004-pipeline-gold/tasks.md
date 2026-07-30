# Tasks — 0004-pipeline-gold

- [x] `domain/zone.py` (`Zone`, `zone_for`) + testes (sem Spark)
- [x] `pipeline.py`: `_ensure_gold_table` (validado contra MinIO real)
- [x] `pipeline.py`: `_build_gold_query` com `groupBy(window(...), zona)`, sink `append` temporario
- [x] Trocar sink para `MERGE INTO` (upsert); validar que janela atualizada nao duplica
- [x] Cablear bronze + silver + gold no `main()`
- [x] Teste de integracao ponta a ponta (agregacao + upsert)
- [x] Definition of Done (ruff, mypy --strict, pytest, lint-imports)
- [x] Status marcado `concluido` no índice de specs (`.claude/specs/README.md`)

## Pendente (fora desta fatia)

- [ ] Metrica "aproximacoes de porto" — depende de dataset de portos brasileiros (ADR 0010)
