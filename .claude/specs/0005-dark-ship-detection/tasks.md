# Tasks — 0005-dark-ship-detection

- [x] `domain/detection.py` (`should_watch`, `evaluate_silence`) + testes — ja
      existente desde antes desta fatia (ADR 0006)
- [x] `pipeline.py`: processador `transformWithStateInPandas` (codigo escrito)
- [x] Cablear no `main()` junto de bronze/silver/gold
- [x] Teste de integracao (`test_pipeline_detection_integration.py`)
- [x] Rodar Definition of Done completa apos consolidar com spec 0006 (ruff, format,
      mypy --strict, lint-imports, pytest -m "not integration": todos verdes em
      2026-07-27; testes de integracao nao rodados nesta verificacao — exigem stack
      docker de pe)
- [x] **Commitar** (`5b836a7`, 2026-07-27)
- [ ] Rodar teste de integracao ate o fim (tentativa em 2026-07-30 abortada apos
      >10min no teste `bronze` sem terminar — investigar gargalo antes de tentar de
      novo, ver spec.md)
- [ ] Marcar status `concluido` no índice de specs apos rodar integration tests
