# 0009 — Hexagonal sobre Spark

- Status: aceito
- Data: 2026-07-03

## Contexto

A regra de arquitetura do ecossistema e hexagonal estrita (dominio puro; ports como
`typing.Protocol`; adapters injetados na composition root; regra de dependencia validada
por `import-linter` no CI). Frameworks de dados distribuidos resistem a isso: e comum a
logica de negocio (a heuristica de deteccao, o enriquecimento) nascer embutida em UDFs,
em `DataFrame` encadeado e em `StatefulProcessor` acoplados a `SparkSession`, ao cliente
Kafka e ao writer Iceberg. O resultado tipico e logica de dominio so testavel subindo um
cluster — lento, fragil e o oposto da cultura de teste do projeto.

## Decisao

Aplicar a arquitetura hexagonal ao pipeline Spark, mantendo o **nucleo de decisao puro** e
o **Spark/Kafka/Iceberg/PostgreSQL/WebSocket como adapters**.

- **Dominio puro:** a heuristica de escuro ([ADR 0006](0006-heuristica-navio-no-escuro.md)),
  as regras de anomalia, a derivacao de tipo de embarcacao e a logica de transicao de
  estado do `StatefulProcessor` sao funcoes/objetos Python puros sobre value objects
  (posicao, identidade, estado da embarcacao) — sem `SparkSession`, sem I/O, sem tipos do
  PySpark no dominio.
- **Ports (`typing.Protocol`):** leitura da fonte, publicacao/consumo de eventos, escrita
  no lakehouse e no serving sao interfaces definidas junto de quem as consome.
- **Adapters:** cliente WebSocket aisstream.io, producer/consumer Kafka, reader/writer
  Iceberg, writer PostgreSQL e a propria `SparkSession` sao implementacoes injetadas.
- **Composition root:** a montagem (criar sessao, cablear sources/sinks, registrar o
  `StatefulProcessor`) ocorre so no entrypoint. O `transformWithState` invoca o dominio
  puro; o operador Spark e a casca.
- **Teste:** o dominio e testado sem cluster; a logica stateful e verificada lendo o estado
  como DataFrame via **State Data Source** do Spark 4
  ([ADR 0005](0005-transformwithstate-vs-janela.md)).

## Alternativas consideradas

- **Logica direto em UDFs/DataFrame acoplado ao Spark (o "jeito PySpark"):** menos
  cerimonia e idiomatico para muitos times, mas amarra a regra de negocio ao runtime,
  exige cluster para testar dominio e viola a regra de dependencia do ecossistema.
  Rejeitado.
- **Hexagonal so na borda (adapters), com dominio ainda dependendo de tipos PySpark:**
  meio-termo comum, mas basta um `import pyspark` no dominio para o `import-linter`
  reprovar e para o teste unitario voltar a exigir Spark. Rejeitado — a fronteira e binaria.

## Consequencias

- (+) Heuristica e transicoes de estado testaveis em milissegundos, sem cluster — sustenta
  "teste antes/junto da implementacao".
- (+) A regra de dependencia hexagonal do ecossistema vale tambem aqui, validada por
  `import-linter` no CI; consistencia com data-platform e dbt-platform.
- (+) Trocar Iceberg por outro formato, ou Kafka por outro broker, e trocar adapter — o
  dominio nao muda. Melhor argumento de sabatina sobre desacoplamento.
- (-) Mais indirecao (ports/adapters/mapeamento entre value objects do dominio e Rows do
  Spark) do que PySpark idiomatico. Custo assumido e coerente com o padrao do ecossistema;
  sem abstracao especulativa — port so se cria com adapter concreto presente.
- (-) A ponte entre value objects puros e a serializacao do estado do `transformWithState`
  exige mapeamento explicito de schema. Isolado nesse mapeamento; o dominio permanece
  ignorante do Spark.
