# 0001 — Kafka entre o WebSocket e o Spark

- Status: aceito
- Data: 2026-07-03

## Contexto

A fonte de dados (aisstream.io) e uma API WebSocket que empurra AIS global em tempo
real (~300 msg/s no firehose). O servico tem um comportamento de engenharia
documentado e nao negociavel: **encerra a conexao se a fila TCP do cliente crescer
alem do limite**. Ou seja, o consumidor precisa drenar as mensagens no ritmo em que
elas chegam, senao perde a conexao inteira (e, com ela, a continuidade do estado de
deteccao).

Spark Structured Streaming processa em micro-batches com latencia variavel
(planejamento, shuffle, escrita em sink, checkpoint). Se o cliente WebSocket
alimentasse o Spark diretamente, qualquer pausa do processamento (um batch mais lento,
um GC, um restart) propagaria backpressure ate o socket e derrubaria a conexao com a
fonte. Acoplar ingestao e processamento no mesmo processo transforma um soluco de
processamento em perda de dado na origem.

## Decisao

Colocar **Apache Kafka (modo KRaft) entre o adapter WebSocket e o Spark**.

- O adapter WebSocket tem uma unica responsabilidade: manter a conexao viva (reconexao
  com backoff, isolamento de backpressure) e publicar cada mensagem AIS no Kafka com
  **chave = MMSI**.
- O Spark consome do Kafka no seu proprio ritmo, via offsets e consumer group.
- A chave por MMSI garante **ordem por embarcacao** dentro de uma particao e
  **paralelismo entre embarcacoes** entre particoes — exatamente o que o processador
  stateful por MMSI precisa.

## Alternativas consideradas

- **WebSocket alimentando o Spark diretamente** (via `foreachBatch` de um source
  customizado ou socket source): elimina uma peca de infra, mas acopla a saude da
  conexao a origem ao ritmo do processamento — a causa exata do problema. Rejeitado.
- **Buffer em memoria / fila local no processo de ingestao**: absorve soluco curto,
  mas nao sobrevive a restart, nao da replay e nao escala horizontalmente. Rejeitado.
- **Redis Streams / NATS JetStream**: resolveriam o desacoplamento, mas Kafka e o
  padrao de mercado para o objetivo de carreira (particionamento, consumer groups,
  offsets, retencao para replay) e e o que o projeto quer exercitar de proposito.

## Consequencias

- (+) A saude da conexao com a aisstream fica isolada do ritmo do Spark: um batch lento
  nao derruba a origem.
- (+) **Replay**: reprocessar do offset zero (ou de um ponto) sem retocar a fonte —
  base do modelo Kappa ([ADR 0003](0003-kappa-em-vez-de-lambda.md)).
- (+) Particionamento por MMSI da ordem-por-navio e paralelismo entre navios de graca.
- (-) Mais uma peca de infra para subir e operar (broker KRaft no docker-compose).
  Mitigado por KRaft (sem ZooKeeper) e compose versionado.
- (-) Introduz semantica de entrega a ser tratada no consumo (offsets, commit) para
  garantir exactly-once fim-a-fim — ver
  [ADR 0008](0008-exactly-once-checkpoint-sink-idempotente.md).
