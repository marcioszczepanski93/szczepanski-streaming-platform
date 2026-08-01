# Spec 0006 — Sink PostgreSQL (estado corrente + alertas)

**Status:** em progresso, commitado (`5b836a7`, 2026-07-27). Testes de integracao do
sink Postgres propriamente ditos (`test_postgres_sink.py`) passaram em 2026-07-30; o
que ficou pendente/abortado foram os testes de integracao do pipeline completo
(`test_pipeline_detection_integration.py`), ver [[0005-dark-ship-detection]].
Deprioritizado por ora.

## Objetivo

Persistir de forma idempotente o estado corrente por embarcacao e os alertas de
navio no escuro no PostgreSQL — fronteira de dados que esta plataforma possui
(dono do schema, ao contrario do lakehouse que e so leitura para dbt/Airflow).

## Requisitos

1. `vessel_current_state` — upsert por chave = MMSI: ultima posicao, rumo,
   velocidade, status, identidade conhecida, instante do ultimo sinal.
2. `dark_ship_alerts` — upsert por chave deterministica (MMSI + instante do ultimo
   sinal): ultima posicao conhecida, momento em que "apagou".
3. Toda escrita idempotente por chave ([ADR 0008](../../../docs/adr/0008-exactly-once-checkpoint-sink-idempotente.md));
   um replay do mesmo intervalo nao duplica alerta nem corrompe o estado corrente.
4. Schema gerido por migration Alembic revisada, nunca alterado a mao.
5. `upsert_many`: um INSERT multi-linha por micro-batch (nao insert-por-linha), com
   dedup interno por chave — fix de performance sobre a primeira versao.

## Criterios de aceite

- Estado corrente e alertas gravados de forma idempotente.
- `test_postgres_sink.py` cobre o `upsert_many` e a idempotencia.

## Fora de escopo

- Leitura/serving via API (fase 4 do roadmap — FastAPI + mapa, ver
  `.claude/specs/README.md`).

## Referencias

- [ADR 0008 — Exactly-once, checkpoint e sink idempotente](../../../docs/adr/0008-exactly-once-checkpoint-sink-idempotente.md)
- [[0005-dark-ship-detection]] — origem dos alertas persistidos aqui
- [[feedback_tdd_async_code_quality]] (memoria — motivo do fix de performance ter
  sido priorizado sobre outras otimizacoes mapeadas)
