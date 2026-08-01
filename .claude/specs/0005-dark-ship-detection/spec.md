# Spec 0005 — Deteccao stateful de navio no escuro

**Status:** em progresso, commitado (`5b836a7`, 2026-07-27). Tentativa de rodar os
testes de integracao em 2026-07-30 abortada pelo usuario apos >10min num unico teste
(`bronze`) sem terminar — ambiente Spark local sub-provisionado ou lento demais nesta
maquina, causa nao investigada a fundo. Deprioritizado por ora; MVP ja validado
manualmente (ingestion real ponta a ponta, DoD unitaria verde). Retomar quando houver
tempo pra investigar o timeout, ou rodar teste a teste com timeout curto pra achar o
gargalo exato.

## Objetivo

Detectar embarcacoes que cessam a transmissao AIS ("no escuro") distinguindo lacuna
suspeita de lacuna de cobertura, via `transformWithStateInPandas` com um timer nativo
por MMSI. Fecha o criterio de aceite central do MVP (ver "Criterios de aceite").

## Requisitos

1. Timer nativo renovado a cada `PositionReport` do MMSI.
2. Alerta ao expirar o timer **somente se**: navegando (`underway` + `SOG` acima do
   limiar) **e** em zona de boa cobertura AIS — heuristica de
   [ADR 0006](../../../docs/adr/0006-heuristica-navio-no-escuro.md).
3. Nucleo de decisao (`should_watch`/`evaluate_silence`) em `domain/detection.py`,
   puro, sem Spark — o `StatefulProcessor` so orquestra estado + timer.
4. TTL para expurgar estado de embarcacoes inativas.

## Criterios de aceite

- Alerta emitido apenas sob as tres condicoes do ADR 0006, verificado por teste
  unitario da logica stateful via State Data Source.
- Teste de integracao ponta a ponta contra o stack real
  (`test_pipeline_detection_integration.py`).

## Fora de escopo

- Anomalias adicionais (mudanca brusca de rota, geofence, loitering, rendezvous) —
  fase 3 do roadmap (ver `.claude/specs/README.md`), specs futuras.
- Escrita em PostgreSQL — [[0006-postgres-sink]] (sink separado, mesmo pipeline).

## Referencias

- [ADR 0005 — transformWithState vs janela](../../../docs/adr/0005-transformwithstate-vs-janela.md)
- [ADR 0006 — Heuristica de navio no escuro](../../../docs/adr/0006-heuristica-navio-no-escuro.md)
- [[feedback_tdd_async_code_quality]] (memoria — motivo de otimizacoes de performance
  correlatas ainda nao terem sido feitas)
