# Plan — 0005-dark-ship-detection

## Decisoes de design

- **Processador `transformWithStateInPandas` dedicado**, separado do processador de
  enriquecimento da silver (spec 0003) — estado e finalidade diferentes (identidade
  vs. deteccao de silencio), mesma primitiva Spark (ADR 0005).
- **Nucleo de decisao em `domain/detection.py`** (`should_watch`, `evaluate_silence`)
  — testavel via State Data Source sem cluster Spark real (ADR 0009).
- **Timer nativo do Spark** (nao polling/varredura periodica) renovado a cada
  `PositionReport` recebido do MMSI — expira e dispara avaliacao de alerta.

## Arquivos (nao commitados)

- `composition/pipeline.py` — processador de deteccao (+~314 linhas), cableado junto
  de bronze/silver/gold no `main()`.
- `tests/composition/test_pipeline_detection_integration.py` (`@pytest.mark.integration`).

## Ordem de execucao

1. Confirmar `domain/detection.py` (ja existente e testado) cobre os tres criterios
   do ADR 0006 sem alteracao.
2. `pipeline.py`: processador `transformWithStateInPandas` (timer + delega a
   `should_watch`/`evaluate_silence`).
3. Cablear no `main()` junto de bronze/silver/gold.
4. Teste de integracao ponta a ponta.
5. Definition of Done completa (ruff, mypy --strict, pytest, lint-imports).
6. Commitar (ver tasks.md — pendente).

## Verificacao

- `uv run pytest tests/domain/test_detection.py -q` — verde, sem infra.
- `uv run mypy --strict .` / `uv run ruff check .` / `ruff format .` — sem erro.
- `uv run lint-imports` — regra hexagonal intacta.
- `test_pipeline_detection_integration.py` verde (`pytest -m integration`).
