# Spec 0002 — Pipeline bronze (Kafka -> Iceberg)

**Status:** concluida (commit `19fa170`)

## Objetivo

Persistir as mensagens AIS do topico Kafka `ais.raw` na camada bronze do lakehouse
Iceberg, com schema enforcement por tipo de mensagem e roteamento de payload
malformado para dead-letter, sem derrubar o stream. Fatia 1 do pipeline de
streaming (bronze -> silver -> gold + deteccao stateful).

## Requisitos

1. Ler `ais.raw` como streaming source (Kafka).
2. Aplicar schema enforcement por `kind` de mensagem AIS (`PositionReport`,
   `VesselIdentity`) — ver `domain/ais.py`.
3. Payload que nao decodifica ou nao bate o schema esperado vai para
   `local.bronze.ais_dead_letter`, sem interromper o processamento do restante do batch.
4. Payload valido vai para `local.bronze.ais_raw`, append-only, particionado por
   `ingestion_date`/`kind`.
5. Catalogo Iceberg tipo `hadoop` sobre MinIO, configurado via env vars.

## Criterios de aceite

- Mensagem valida chega em `local.bronze.ais_raw`; mensagem malformada chega em
  `local.bronze.ais_dead_letter`; nenhuma das duas derruba a query.
- Teste de integracao (`pytest -m integration`) publica uma mensagem valida e uma
  malformada e confere o roteamento nas duas tabelas.

## Fora de escopo

- Decomposicao do payload em colunas tipadas (trabalho da silver, spec 0003).
- Dedup e enriquecimento (silver).

## Referencias

- [ADR 0004 — Iceberg](../../../docs/adr/0004-iceberg-como-formato-de-tabela.md)
- [ADR 0009 — Hexagonal sobre Spark](../../../docs/adr/0009-hexagonal-sobre-spark.md)
- [[0003-pipeline-silver]] — proxima fatia (le esta tabela como streaming source)
