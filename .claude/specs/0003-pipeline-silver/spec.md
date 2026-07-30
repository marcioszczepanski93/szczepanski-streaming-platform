# Spec 0003 — Pipeline silver (dedup + watermark + enriquecimento estatico)

**Status:** concluida (commit `19fa170`)

## Objetivo

Deduplicar mensagens AIS repetidas, aplicar watermark para dado atrasado, e
enriquecer cada `PositionReport` com a `VesselIdentity` mais recente conhecida do
mesmo MMSI, tratando a chegada assincrona da estatica. Fatia 2 do pipeline de
streaming (segue [[0002-pipeline-bronze]]).

## Requisitos

1. Ler `local.bronze.ais_raw` como streaming source (nao o Kafka novamente).
2. Deduplicar por `(kind, mmsi, payload)` dentro do watermark.
3. Enriquecer posicao com identidade via estado por MMSI (`transformWithState`),
   nunca via join stream-stream (ver ADR 0007).
4. Posicao sem estatica conhecida sai com identidade `unknown`/`has_identity=false`,
   nunca descartada.
5. Deriva tipo de embarcacao a partir da identidade quando disponivel.

## Criterios de aceite

- Posicao publicada antes da estatica do mesmo MMSI sai com `has_identity=false`;
  posicao publicada depois sai enriquecida.
- Teste de integracao (`pytest -m integration`) cobre os dois casos.

## Fora de escopo

- Agregacoes por janela/zona (gold, spec 0004).
- Deteccao de navio no escuro (spec 0005) — reaproveita a mesma primitiva
  `transformWithState`, mas e um processador distinto.

## Referencias

- [ADR 0005 — transformWithState vs janela](../../../docs/adr/0005-transformwithstate-vs-janela.md)
- [ADR 0007 — Enriquecimento estatico via join stateful](../../../docs/adr/0007-enriquecimento-estatico-join.md)
- [[0002-pipeline-bronze]] — fatia anterior (fonte deste pipeline)
- [[0004-pipeline-gold]], [[0005-dark-ship-detection]] — consomem esta tabela
