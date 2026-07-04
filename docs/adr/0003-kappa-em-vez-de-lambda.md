# 0003 — Kappa em vez de Lambda

- Status: aceito
- Data: 2026-07-03

## Contexto

A plataforma serve simultaneamente duas necessidades: **tempo real** (deteccao de navio
no escuro, estado corrente por embarcacao) e **analitico historico** (densidade de
trafego por zona, acuracia de deteccao ao longo do tempo, marts dbt). A pergunta de
arquitetura e como reconciliar o caminho de streaming com o caminho de reprocessamento
em lote sem manter duas verdades divergentes.

A arquitetura **Lambda** classica resolve isso com duas camadas paralelas: uma *batch
layer* que recomputa a verdade a partir do dado bruto e uma *speed layer* que aproxima em
tempo real; a serving layer concilia as duas. O custo conhecido e manter **a mesma logica
de negocio implementada duas vezes** (batch e stream), com o risco permanente de as duas
divergirem.

A arquitetura **Kappa** (Jay Kreps, 2014) elimina a batch layer: o log de eventos e a
unica fonte da verdade e o mesmo pipeline de streaming serve tempo real e reprocessamento,
este ultimo via **replay** do log.

## Decisao

Adotar **Kappa**: o stream e a fonte unica da verdade; reprocessamento por replay.

- O log do Kafka ([ADR 0001](0001-kafka-entre-websocket-e-spark.md)) e a camada de
  ingestao reprodutivel; o bronze em Iceberg
  ([ADR 0004](0004-iceberg-como-formato-de-tabela.md)) e o dado bruto persistido e
  reprocessavel.
- Correcao de logica (nova heuristica, bug em transformacao) => reprocessar do bronze /
  do offset, gerando as camadas silver/gold de novo. Nao existe um segundo pipeline batch
  computando a mesma coisa.
- O Airflow NAO e uma batch layer: cuida apenas de **manutencao** do lakehouse
  (compaction, expiracao de snapshots) e de **backfill** pontual — operacoes de
  infraestrutura, nao de logica de negocio duplicada.

## Alternativas consideradas

- **Lambda (batch + speed)**: historicamente robusto e tolera reprocessamento pesado, mas
  duplica a logica de deteccao/agregacao em dois runtimes, dobra a superficie de
  manutencao e testes e e a origem classica de divergencia batch-vs-stream. Vai contra o
  posicionamento do projeto como plataforma de tempo real. Rejeitado.
- **So streaming, sem dado bruto persistido**: mais simples, mas sem bronze reprodutivel
  nao ha replay real alem da janela de retencao do Kafka — inviabiliza reprocessar
  historico longo. Rejeitado; o bronze em Iceberg e o que torna o Kappa pratico aqui.

## Consequencias

- (+) **Uma** implementacao de cada regra de negocio -> menos codigo, menos divergencia,
  testes num lugar so.
- (+) Escala pelo mesmo eixo do tempo real (particoes Kafka + paralelismo Spark), sem
  escalar um segundo cluster batch.
- (+) Reprocessamento honesto por replay, coerente com exactly-once via checkpoint/sink
  idempotente ([ADR 0008](0008-exactly-once-checkpoint-sink-idempotente.md)).
- (-) Reprocessar historico grande re-executa o pipeline de streaming em modo catch-up,
  que pode ser mais lento que um job batch dedicado e otimizado. Aceitavel: reprocesso e
  evento raro; a retencao do bronze e o particionamento por tempo limitam o escopo.
- (-) Exige disciplina de versionamento de estado e de schema para que um replay produza
  resultado deterministico. Endereeado no design da camada stateful (TTL, schema do
  estado) e do enriquecimento ([ADR 0007](0007-enriquecimento-estatico-join.md)).
