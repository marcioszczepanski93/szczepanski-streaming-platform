# Tasks — 0003-pipeline-silver

- [x] `bronze_codec.py`: expor `parse_position_report`/`parse_vessel_identity` + testes
- [x] `domain/enrichment.py` (`enrich_position`) + testes (sem Spark)
- [x] `pipeline.py`: `_ensure_silver_table` (validado contra MinIO real)
- [x] `pipeline.py`: `_build_silver_query` com `StatefulProcessor` completo
- [x] Cablear bronze + silver no `main()`; validar TTL/watermark manualmente
- [x] Teste de integracao ponta a ponta (posicao antes/depois da estatica)
- [x] Definition of Done (ruff, mypy --strict, pytest, lint-imports)
- [x] Status marcado `concluido` no índice de specs (`.claude/specs/README.md`)
