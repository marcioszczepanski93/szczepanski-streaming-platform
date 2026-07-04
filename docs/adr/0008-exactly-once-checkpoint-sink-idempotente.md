# 0008 — Exactly-once por checkpoint e sink idempotente

- Status: aceito
- Data: 2026-07-03

## Contexto

Um alerta de "navio no escuro" duplicado, uma contagem de densidade inflada por
reprocessamento ou um estado corrente sobrescrito com valor antigo corroem a confianca no
sistema. Ao mesmo tempo, falhas e restarts sao normais em streaming (deploy, OOM, perda de
worker), e o modelo Kappa ([ADR 0003](0003-kappa-em-vez-de-lambda.md)) faz do **replay**
uma operacao esperada. Logo, o pipeline precisa produzir o **mesmo resultado** quer um
micro-batch rode uma vez, quer rode de novo apos falha.

Spark Structured Streaming oferece garantia **exactly-once fim-a-fim** apenas quando duas
condicoes se combinam: (1) a fonte e **reprodutivel** por offset e (2) o sink e
**idempotente ou transacional** em relacao ao identificador de batch. Sem as duas, o padrao
real e at-least-once, com duplicatas em falha.

## Decisao

Garantir exactly-once combinando checkpoint com sinks idempotentes:

- **Fonte reprodutivel:** Kafka com offsets versionados no **checkpoint** do Spark; ao
  reiniciar, o Spark retoma do offset commitado, reprocessando exatamente o batch nao
  finalizado.
- **Sink lakehouse (Iceberg):** escrita transacional por micro-batch; o `epochId`/batch id
  torna o append idempotente (um replay do mesmo batch nao duplica linhas no bronze).
- **Sink PostgreSQL (estado corrente e alertas):** escrito via `foreachBatch` com
  **UPSERT** por chave — estado corrente com chave = MMSI; alertas com chave
  deterministica (MMSI + instante do ultimo sinal do evento de escuro). Reaplicar o mesmo batch produz o
  mesmo estado final; um alerta reprocessado colide na chave e nao vira duplicata.
- **Checkpoint por query** em local duravel (volume/MinIO), nunca compartilhado entre
  queries.

## Alternativas consideradas

- **At-least-once + deduplicacao a jusante:** aceitar duplicatas e limpar depois (ex.:
  `SELECT DISTINCT`, dedup no consumidor). Empurra o problema para todo leitor e nao
  protege escritas com efeito colateral (um alerta emitido duas vezes). Rejeitado como
  estrategia primaria; a deduplicacao no silver trata *repeticao da fonte AIS*, nao
  reprocessamento de batch.
- **Sinks append-only sem chave idempotente:** mais simples, mas todo replay duplica.
  Incompativel com o modelo Kappa, onde replay e rotina. Rejeitado.
- **Transacao distribuida (2PC) entre Iceberg e PostgreSQL:** exactly-once "perfeito"
  atomico entre os dois sinks, mas complexidade e fragilidade desproporcionais. Rejeitado;
  a idempotencia por chave em cada sink entrega a garantia pratica sem 2PC.

## Consequencias

- (+) Replay (deploy, falha, reprocessamento Kappa) nao gera alerta duplicado nem infla
  agregacao — a garantia que o valor investigativo exige.
- (+) A idempotencia e propriedade de **design de cada sink** (padrao global do
  ecossistema), nao um patch — testavel reaplicando o mesmo batch.
- (-) UPSERT e escrita transacional custam mais que append cru (indice de chave no
  Postgres, commit Iceberg por batch). Aceitavel frente ao volume costeiro
  ([ADR 0002](0002-bounding-box-costa-brasileira.md)).
- (-) Exige checkpoint duravel e disciplinado por query; um checkpoint corrompido/perdido
  forca reprocessar. Mitigado por checkpoint em storage duravel e monitoramento de
  `StreamingQueryProgress`.
