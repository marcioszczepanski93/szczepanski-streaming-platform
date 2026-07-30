# Spec 0004 — Pipeline gold (agregacoes por janela/zona)

**Status:** concluida (commit `19fa170`); "aproximacoes de porto" adiada (ver Pendente)

## Objetivo

Agregar a camada silver por janela de event-time e zona geografica: densidade de
trafego (contagem de MMSIs distintos) e velocidade media. Fatia 3 do pipeline de
streaming (segue [[0003-pipeline-silver]]).

## Requisitos

1. Ler `local.silver.vessel_position` como streaming source.
2. Agregar por janela tumbling de event-time + zona (grade lat/lon,
   [ADR 0010](../../../docs/adr/0010-zona-como-grade-geografica.md)).
3. Calcular `vessel_count` (MMSIs distintos) e `avg_speed_over_ground` numa unica
   agregacao/tabela.
4. Escrever via upsert idempotente (`MERGE INTO`) por `(window_start, window_end,
   zone_latitude, zone_longitude)` — nao `append`, que duplicaria janelas reemitidas.

## Criterios de aceite

- Duas posicoes do mesmo MMSI na mesma janela/zona produzem `vessel_count=1` e a
  media correta de velocidade.
- Execucao subsequente na mesma janela/zona atualiza a linha via `MERGE INTO`, sem
  duplicar.
- Teste de integracao (`pytest -m integration`) cobre ambos.

## Fora de escopo (pendente)

- **Aproximacoes de porto**: terceira metrica gold prevista na visao original do
  produto; exige dataset de portos brasileiros que o projeto nao tem. Ver ADR 0010.

## Referencias

- [ADR 0005](../../../docs/adr/0005-transformwithstate-vs-janela.md)
- [ADR 0008 — Exactly-once](../../../docs/adr/0008-exactly-once-checkpoint-sink-idempotente.md)
- [ADR 0010 — Zona como grade geografica](../../../docs/adr/0010-zona-como-grade-geografica.md)
