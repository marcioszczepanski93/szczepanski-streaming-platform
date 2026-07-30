# Spec 0001 — Ingestion adapter (WebSocket aisstream.io -> Kafka)

**Status:** concluida (commit `d4f3a2a`), exceto conexao real testada (ver
"Fora de escopo" abaixo)

## Objetivo

Manter uma conexao WebSocket viva com a aisstream.io, decodificar mensagens AIS
para os value objects de dominio, e publicar no Kafka particionado por MMSI, com
isolamento de backpressure e reconexao com backoff.

## Fonte de dados

**aisstream.io** — WebSocket AIS global em tempo real, gratuito.

- Endpoint `wss://stream.aisstream.io/v0/stream`; chave via registro (secret,
  nunca commitada — vem de `.env`).
- Assinatura com `BoundingBoxes` (obrigatoria); `FiltersShipMMSI` e
  `FilterMessageTypes` opcionais.
- Mensagens relevantes: `PositionReport` (dinamica: lat/lon, SOG, COG, status de
  navegacao) e `ShipStaticData` (estatica: MMSI, IMO, nome, tipo, dimensoes,
  destino, ETA).
- **MMSI** e o identificador unico da embarcacao — chave de particionamento e de
  estado em todo o pipeline.
- **Restricao operacional da fonte:** o servico encerra a conexao se a fila TCP
  do cliente crescer alem do limite — exige isolamento de backpressure.
- **Limite honesto de cobertura:** AIS terrestre e forte na costa e fraco em mar
  aberto; a heuristica de deteccao (ver [[0005-dark-ship-detection]]) so alerta
  em zona de boa cobertura.

## Requisitos

1. Assinar o endpoint com `BoundingBoxes` (obrigatorio,
   ver [ADR 0002](../../../docs/adr/0002-bounding-box-costa-brasileira.md)).
2. Reconectar automaticamente apos queda, com backoff exponencial deterministico;
   `attempt` reseta a qualquer mensagem recebida (nao so bem formadas).
3. Publicar no Kafka com chave = MMSI.
4. Isolar backpressure: nunca deixar a fila TCP do cliente aisstream crescer alem do
   limite que causa desconexao forcada pelo servidor (ver
   [ADR 0001](../../../docs/adr/0001-kafka-entre-websocket-e-spark.md)).
5. Mensagem malformada vira dead-letter local, sem derrubar o loop de ingestao.

## Criterios de aceite

- Conexao WebSocket estavel sob o volume do bounding box configurado, com
  reconexao automatica apos queda, sem ser encerrada por backpressure.
- `composition/ingestion.py::main()` cablea tudo a partir de env vars.

## Fora de escopo

- Processamento Spark (bronze em diante — [[0002-pipeline-bronze]] e seguintes).
- Validacao contra a API real da aisstream.io em producao (pendente — API key
  configurada em `.env`, teste real ainda nao concluido; ver `tasks.md`).

## Referencias

- [ADR 0001](../../../docs/adr/0001-kafka-entre-websocket-e-spark.md)
- [ADR 0002](../../../docs/adr/0002-bounding-box-costa-brasileira.md)
- [ADR 0009](../../../docs/adr/0009-hexagonal-sobre-spark.md)
