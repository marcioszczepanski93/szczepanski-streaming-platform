# Design — szczepanski-streaming-platform

> Terceiro pilar do ecossistema (`data-platform`, `dbt-platform`,
> `streaming-platform`): plataforma de processamento em tempo real. Cobre os gaps de
> Spark/processamento distribuído e streaming sobre uma dor real do mundo, com dado
> público vivo e zero associação ao trabalho proprietário. Caso de uso central:
> detecção de embarcações "no escuro" (AIS). Documento de design; `spec.md` formal e
> ADRs derivam daqui.

---

## 1. Objetivo e posicionamento

Terceiro pilar do ecossistema open-source — processamento em tempo real —
completando orquestração batch (data-platform) e engenharia analítica
(dbt-platform). Alvo: **Engenheiro de Dados Pleno**. O projeto exercita Kafka
(streaming) e Spark (processamento distribuído) de forma integrada e resolve um
problema real: identificar embarcações que **desligam o transponder AIS**, padrão
usado para detectar pesca ilegal, evasão de sanções e contrabando.

## 2. A dor real

Embarcações comerciais com 300+ de tonelagem bruta são obrigadas por convenção
internacional (IMO) a transmitir identidade, posição, rumo e velocidade via AIS
continuamente. Quando uma embarcação **cessa a transmissão** ("goes dark"), a
lacuna de sinal é um indicador investigativo real. O desafio de engenharia não é
detectar ausência ingênua de sinal — é **distinguir uma lacuna suspeita** (navio
navegando em zona costeira bem coberta que subitamente silencia) **de uma lacuna
legítima** (saída da cobertura terrestre). Essa modelagem de domínio é o núcleo
técnico e o melhor argumento de sabatina.

## 3. Fonte de dados (real, pública, gratuita)

**aisstream.io** — API WebSocket gratuita de AIS global em tempo real.

- Endpoint: `wss://stream.aisstream.io/v0/stream`; chave gratuita via registro.
- Formato JSON; assinatura com **BoundingBoxes** (obrigatório), **FiltersShipMMSI**
  e **FilterMessageTypes** (opcionais).
- Mensagens: `PositionReport` (dinâmica: lat/lon, SOG, COG, status de navegação),
  `ShipStaticData` (estática: MMSI, IMO, nome, tipo, dimensões, destino, ETA), entre
  outras (incidentes, SAR).
- **MMSI** é o identificador único da embarcação — chave de particionamento natural.
- **Volume e backpressure (fatos de engenharia):** o firehose global gira em torno
  de ~300 msg/s; o serviço encerra a conexão se a fila TCP do cliente crescer além
  do limite. Consequência de design: Kafka entre o WebSocket e o Spark, para
  desacoplar ingestão de processamento e isolar o backpressure.
- **Escopo inicial:** bounding box na costa brasileira / Atlântico Sul para volume
  gerenciável; expansível para escala global (justifica distribuição).
- **Limite honesto:** AIS terrestre tem cobertura forte na costa e lacunas em mar
  aberto. Isso é parte do problema (a heurística só deve alertar em zonas de boa
  cobertura), não um defeito — e reforça a credibilidade da modelagem.

## 4. Arquitetura

```mermaid
flowchart LR
  WS["Ingestion adapter<br/>WebSocket aisstream.io<br/>(reconexão + backpressure)"]
  K[("Apache Kafka · KRaft<br/>particionado por MMSI")]
  PG[("PostgreSQL<br/>estado atual + alertas")]
  LK[("Lakehouse · MinIO S3<br/>Delta · bronze/silver/gold")]
  DBT["dbt · marts analíticos"]
  AF["Airflow · compaction/backfill"]
  API["FastAPI + mapa<br/>navios e alertas ao vivo"]

  WS -->|AIS JSON| K
  K --> SS

  subgraph SS["Spark Structured Streaming 4.x (cluster standalone)"]
    B["Bronze<br/>schema enforcement + dead-letter"]
    S["Silver<br/>dedup + watermark<br/>+ enriquecimento (join estático)"]
    G["Gold<br/>densidade de tráfego por zona / janela"]
    TWS["transformWithState<br/>navio no escuro · anomalias"]
    B --> S --> G
    S --> TWS
  end

  SS -->|append Delta| LK
  SS -->|upsert estado/alertas| PG
  LK --> DBT
  LK --> AF
  PG --> API
```

### Componentes

- **Ingestion adapter (produtor):** cliente WebSocket assíncrono (Python
  `websockets`) para a aisstream.io. Responsabilidades: reconexão com backoff,
  isolamento de backpressure, chave de API via secret, parsing do AIS JSON e
  publicação no Kafka com chave = MMSI. Substitui qualquer gerador sintético — o
  dado é real.
- **Broker:** Apache Kafka em **modo KRaft** (sem ZooKeeper), via docker-compose.
  Tópicos particionados por MMSI (ordem por embarcação; paralelismo entre elas).
- **Motor de stream:** Spark Structured Streaming (PySpark, Spark 4.x) em **cluster
  standalone** (driver + 2 workers) para exercer distribuição e particionamento reais.
- **Lakehouse:** Delta Lake (ou Iceberg) sobre **MinIO** (S3-compatível), arquitetura
  medalhão bronze → silver → gold.
- **Serving:** PostgreSQL com estado corrente por embarcação e alertas ativos.
- **Bridge analítico:** dbt sobre o gold — conecta ao dbt-platform e habilita a
  discussão Lambda vs Kappa.
- **Orquestração:** Airflow para manutenção do lakehouse (compaction, OPTIMIZE/VACUUM)
  e backfill — conecta ao data-platform.
- **Vitrine:** FastAPI + mapa (MapLibre/Leaflet) exibindo embarcações ao vivo e
  alertas de "navio no escuro" na costa brasileira. É o demo que gera notoriedade.

## 5. Camadas de processamento

- **Bronze** — ingestão crua do Kafka; **schema enforcement por tipo de mensagem
  AIS**; payload malformado para dead-letter (não derruba o stream); append em Delta.
- **Silver** — **deduplicação** (mensagens AIS repetem), **watermarking** para late
  data (atrasos de recepção), e **enriquecimento**: join da posição dinâmica com a
  identidade estática (`ShipStaticData`) — join stream-static/stateful, tratando a
  chegada assíncrona da estática. Deriva tipo de embarcação (pesca/tanque/carga).
- **Gold (agregações por janela)** — densidade de tráfego por zona marítima por
  janela (event-time), aproximações de porto, velocidade média por área.
- **Camada stateful (`transformWithState` / `transformWithStateInPandas`)** — o
  destaque técnico, um processador stateful por MMSI:
  - **Detecção de "navio no escuro":** a cada `PositionReport` registra-se/renova-se
    um timer; se o timer expira sem novo sinal **enquanto o navio estava navegando em
    zona de boa cobertura**, emite-se o alerta. É o operador de nova geração do Spark
    4 com **timer nativo** aplicado a uma dor real — o mesmo padrão de heartbeat da
    documentação, aqui resolvendo vigilância marítima.
  - **Anomalia com estado:** mudança brusca de rota/velocidade, entrada em zona
    restrita (geofence), *loitering* (baixa velocidade em área incomum), *rendezvous*
    (duas embarcações convergindo e reduzindo — possível transferência navio-a-navio).
  - **TTL** para expurgar estado de embarcações inativas.
- **Exactly-once:** checkpointing + sinks idempotentes.
- **Testabilidade do estado:** o **State Data Source** do Spark 4 permite ler o
  estado como DataFrame em testes unitários — a lógica stateful é testada sem subir
  cluster, coerente com a cultura de testes do projeto.

## 6. Decisões de engenharia (ADRs a documentar)

| ADR | Decisão / trade-off |
|-----|---------------------|
| Kafka entre WebSocket e Spark | Desacoplar ingestão de processamento; absorver backpressure (a aisstream encerra a conexão sob fila cheia); permitir replay. |
| Escopo do bounding box | Costa brasileira (volume gerenciável, boa cobertura terrestre) vs global (escala). Iniciar costeiro. |
| `transformWithState` vs janela | Detecção de escuro/anomalia é **stateful com timer**; densidade de tráfego é agregação por janela. |
| Heurística de "navio no escuro" | Definir o que conta como suspeito: status *underway* + zona de boa cobertura + expiração de timer, minimizando falso positivo por lacuna de cobertura. Núcleo de modelagem de domínio. |
| Enriquecimento estático | Estratégia de join da identidade (estática, assíncrona) com a posição (dinâmica). |
| Delta vs Iceberg | Escolher um; ambos defensáveis. |
| Lambda vs Kappa | Definir arquitetura e reconciliação stream×batch. |
| Estratégia exactly-once | Checkpoint + idempotência de sink; discutir garantias e limites. |
| Hexagonal sobre Spark | Transformações e `StatefulProcessor` puros e testáveis; Spark/Kafka/Delta/WebSocket como adapters. |

## 7. Padrões de engenharia (não negociáveis)

- **Arquitetura hexagonal:** lógica de detecção e o `StatefulProcessor` como domínio
  puro e unit-testável; sessão Spark, cliente WebSocket, readers/writers Kafka/Delta/PG
  como adapters injetados na composition root.
- **Qualidade:** ruff, mypy `--strict`, pytest (com State Data Source para o estado),
  pre-commit, CI em GitHub Actions.
- **Contratos de dados:** schema enforcement no bronze; contrato validado no gold.
- **Observabilidade:** métricas de lag, throughput e `StreamingQueryProgress`;
  monitoramento de saúde da conexão WebSocket.
- **Infra reproduzível:** docker-compose sobe a stack (Kafka KRaft, cluster Spark,
  MinIO, PostgreSQL, Airflow).
- **Documentação:** ADRs numerados; `spec.md`; README como landing page com o
  diagrama e um GIF do mapa com alertas.
- **Fundamentação:** decisões ancoradas na documentação oficial do Spark 4.x, do
  Kafka e da aisstream.io.

## 8. Escopo do MVP e faseamento

- **MVP (já demonstrável):** adapter WebSocket → Kafka (KRaft) → Spark Structured
  Streaming → Delta no MinIO (bronze/silver) → **um** detector de "navio no escuro"
  via `transformWithState` → PostgreSQL → mapa simples. Bounding box na costa
  brasileira para volume controlado.
- **Fase 2 — Enriquecimento e analítico:** join estático (identidade), agregações
  gold, dbt sobre o gold.
- **Fase 3 — Detectores adicionais:** geofence de zonas restritas, loitering,
  rendezvous; Airflow para compaction/backfill.
- **Fase 4 — Vitrine:** mapa polido com alertas ao vivo e o artigo técnico
  (enquadrando o problema de engenharia: streaming geoespacial stateful, distinção
  entre lacuna suspeita e lacuna de cobertura).

## 9. O que o projeto exercita (para a sabatina)

- **Streaming:** Kafka (KRaft, particionamento por MMSI, consumer groups, offsets),
  ingestão via WebSocket com reconexão e **backpressure real**, event-time,
  watermarking, late data, deduplicação, dead-letter.
- **Spark distribuído:** Structured Streaming, cluster standalone, particionamento,
  agregações por janela, **`transformWithState`** (timers, TTL, schema evolution),
  join stream-static, checkpointing, exactly-once, State Data Source para testes.
- **Lakehouse:** medalhão, Delta/Iceberg, object storage S3 (MinIO), compaction.
- **Arquitetura:** Lambda vs Kappa, hexagonal aplicada a stream, modelagem de domínio
  (heurística de detecção) sob incerteza de dados.
- **Integração:** Airflow + dbt + PostgreSQL + FastAPI + mapa no mesmo sistema.

## 10. Hardware e viabilidade

Carga de CPU/RAM/IO — a GPU é irrelevante. Escopar o bounding box à costa brasileira
reduz drasticamente as ~300 msg/s do firehose global, mantendo volume tratável em
desktop. Cluster Spark standalone modesto (driver + 2 workers) somado a Kafka, MinIO
e PostgreSQL cabe confortavelmente; a gestão de backpressure e volume é um argumento
de engenharia real, não simulado. Stack local e zero-custo, coerente com o ecossistema.
