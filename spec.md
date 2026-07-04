# spec.md — szczepanski-streaming-platform

> Especificacao formal derivada de `szczepanski-streaming-platform-design.md`. O design
> e a narrativa e a justificativa; este documento e o contrato de escopo, componentes,
> contratos de dados e criterios de aceite que guiam a implementacao. Decisoes nao
> triviais estao registradas em `docs/adr/` e sao referenciadas ao longo do texto.

## 1. Problema

Embarcacoes com 300+ de tonelagem bruta sao obrigadas (convencao IMO) a transmitir
identidade, posicao, rumo e velocidade via AIS de forma continua. Quando uma cessa a
transmissao ("goes dark"), a lacuna e um indicio investigativo (pesca ilegal, evasao de
sancoes, contrabando). O desafio de engenharia nao e detectar ausencia ingenua de sinal,
e **distinguir lacuna suspeita de lacuna de cobertura** — ver
[ADR 0006](docs/adr/0006-heuristica-navio-no-escuro.md).

## 2. Objetivo do sistema

Ingerir AIS em tempo real, detectar embarcacoes no escuro e anomalias com estado por
embarcacao, materializar um lakehouse medalhao para analitico e expor navios e alertas ao
vivo. Terceiro pilar do ecossistema (streaming), complementar a data-platform (batch) e a
dbt-platform (analitico).

## 3. Fonte de dados

**aisstream.io** — WebSocket AIS global em tempo real.

- Endpoint `wss://stream.aisstream.io/v0/stream`; chave gratuita via registro (secret, nunca
  commitada).
- Assinatura com **BoundingBoxes** (obrigatoria; ver
  [ADR 0002](docs/adr/0002-bounding-box-costa-brasileira.md)); `FiltersShipMMSI` e
  `FilterMessageTypes` opcionais.
- Mensagens relevantes: **`PositionReport`** (dinamica: lat/lon, SOG, COG, status de
  navegacao) e **`ShipStaticData`** (estatica: MMSI, IMO, nome, tipo, dimensoes, destino,
  ETA).
- **MMSI** e o identificador unico da embarcacao — chave de particionamento e de estado.
- **Restricao operacional:** a fonte encerra a conexao se a fila TCP do cliente crescer
  alem do limite -> exige isolamento de backpressure
  ([ADR 0001](docs/adr/0001-kafka-entre-websocket-e-spark.md)).
- **Limite honesto:** cobertura AIS terrestre e forte na costa e fraca em mar aberto; a
  heuristica so alerta em zona de boa cobertura.

## 4. Arquitetura logica

```
WebSocket (aisstream) -> Kafka (KRaft, chave=MMSI) -> Spark Structured Streaming 4.x
  -> Bronze (Iceberg)  schema enforcement + dead-letter
  -> Silver (Iceberg)  dedup + watermark + enriquecimento estatico
  -> Gold   (Iceberg)  agregacoes por janela (densidade/velocidade por zona)
  -> Stateful (transformWithState) navio no escuro + anomalias
Sinks: Iceberg no MinIO (lakehouse) + PostgreSQL (estado corrente + alertas)
Consumo: dbt sobre o gold; Airflow para manutencao/backfill; FastAPI + mapa
```

Decisoes estruturais: Kafka intermediario
([ADR 0001](docs/adr/0001-kafka-entre-websocket-e-spark.md)); reconciliacao **Kappa**
([ADR 0003](docs/adr/0003-kappa-em-vez-de-lambda.md)); formato **Iceberg**
([ADR 0004](docs/adr/0004-iceberg-como-formato-de-tabela.md)); hexagonal sobre Spark
([ADR 0009](docs/adr/0009-hexagonal-sobre-spark.md)).

## 5. Componentes

| Componente | Responsabilidade | Tecnologia |
|---|---|---|
| Ingestion adapter | Conexao WebSocket viva (reconexao+backoff, backpressure), parse AIS, publicar no Kafka com chave=MMSI | Python `websockets` (async) |
| Broker | Desacoplar ingestao de processamento; ordem por navio, paralelismo entre navios; retencao p/ replay | Apache Kafka (KRaft) |
| Motor de stream | Bronze/silver/gold + processador stateful | Spark Structured Streaming 4.x, cluster standalone (driver + 2 workers) |
| Lakehouse | Medalhao bronze/silver/gold transacional | Apache Iceberg sobre MinIO (S3) |
| Serving | Estado corrente por embarcacao + alertas ativos | PostgreSQL |
| Bridge analitico | Marts sobre o gold | dbt |
| Orquestracao | Compaction, expire snapshots, backfill | Airflow |
| Vitrine | Navios e alertas ao vivo | FastAPI + mapa (MapLibre/Leaflet) |

## 6. Camadas de processamento (contratos)

- **Bronze** — ingestao crua do Kafka; **schema enforcement por tipo de mensagem AIS**;
  payload malformado vai para **dead-letter** (nao derruba o stream); append em Iceberg.
- **Silver** — **deduplicacao** (AIS repete mensagens), **watermark** para late data, e
  **enriquecimento estatico** (join da posicao com a identidade, tratando chegada
  assincrona da estatica; ver
  [ADR 0007](docs/adr/0007-enriquecimento-estatico-join.md)). Deriva tipo de embarcacao.
  Posicao sem estatica sai com identidade `unknown`, nunca descartada.
- **Gold** — agregacoes por **janela de event-time**: densidade de trafego por zona,
  aproximacoes de porto, velocidade media por area
  ([ADR 0005](docs/adr/0005-transformwithstate-vs-janela.md)).
- **Stateful** (`transformWithState`, um processador por MMSI):
  - **Navio no escuro:** timer nativo renovado a cada `PositionReport`; alerta ao expirar
    sem novo sinal **se** navegando (underway + SOG > limiar) **e** em zona de boa
    cobertura ([ADR 0006](docs/adr/0006-heuristica-navio-no-escuro.md)).
  - **Anomalias:** mudanca brusca de rota/velocidade, geofence de zona restrita,
    *loitering*, *rendezvous* (fase 3).
  - **TTL** para expurgar estado de embarcacoes inativas.
- **Exactly-once:** checkpoint + sinks idempotentes
  ([ADR 0008](docs/adr/0008-exactly-once-checkpoint-sink-idempotente.md)).

## 7. Fronteiras de dados (serving)

Tabelas que ESTA plataforma e dona (PostgreSQL):

- `vessel_current_state` — estado corrente por MMSI (upsert por chave=MMSI): ultima
  posicao, rumo, velocidade, status, identidade conhecida, instante do ultimo sinal.
- `dark_ship_alerts` — alertas ativos/historicos (upsert por chave deterministica
  MMSI + instante do ultimo sinal): ultima posicao conhecida, momento em que "apagou".

Toda escrita e idempotente por chave
([ADR 0008](docs/adr/0008-exactly-once-checkpoint-sink-idempotente.md)). O schema e gerido
por migration revisada (Alembic), nunca alterado a mao.

## 8. Requisitos nao funcionais

- **Idempotencia** em toda escrita e reprocessamento (requisito de design, nao patch).
- **Observabilidade:** metricas de lag e throughput do Kafka, `StreamingQueryProgress`,
  saude da conexao WebSocket.
- **Qualidade:** ruff, mypy `--strict`, pytest (dominio e logica stateful via State Data
  Source, sem cluster), pre-commit, CI GitHub Actions, `import-linter` para a regra
  hexagonal.
- **Infra reproduzivel:** docker-compose sobe Kafka KRaft, cluster Spark, MinIO,
  PostgreSQL, Airflow.
- **Seguranca:** chave da aisstream e credenciais so via `.env`/secret; nunca commitadas.

## 9. Escopo do MVP e faseamento

- **MVP:** adapter WebSocket -> Kafka -> Spark (bronze/silver) -> **um** detector de navio
  no escuro via `transformWithState` -> PostgreSQL -> mapa simples. Bounding box costeiro
  ([ADR 0002](docs/adr/0002-bounding-box-costa-brasileira.md)).
- **Fase 2 — Enriquecimento e analitico:** join estatico completo, agregacoes gold, dbt
  sobre o gold.
- **Fase 3 — Detectores adicionais:** geofence, loitering, rendezvous; Airflow para
  compaction/backfill.
- **Fase 4 — Vitrine:** mapa polido com alertas ao vivo; artigo tecnico.

## 10. Criterios de aceite (MVP)

1. O adapter mantem a conexao WebSocket estavel sob o volume costeiro, com reconexao
   automatica apos queda, sem ser encerrado por backpressure.
2. Mensagens AIS chegam ao Kafka particionadas por MMSI; bronze persiste em Iceberg com
   schema enforcement e roteia malformadas para dead-letter sem derrubar o stream.
3. O detector emite alerta de navio no escuro **apenas** sob as condicoes do
   [ADR 0006](docs/adr/0006-heuristica-navio-no-escuro.md) (underway + boa cobertura +
   timer expirado), verificado por teste unitario da logica stateful via State Data Source.
4. Estado corrente e alertas sao gravados no PostgreSQL de forma idempotente; um replay do
   mesmo intervalo nao duplica alerta nem corrompe o estado corrente.
5. O mapa exibe navios ao vivo e alertas ativos na costa brasileira.
6. Definition of Done do repositorio verde: ruff, mypy `--strict`, pytest, `import-linter`.
