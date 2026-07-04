# 0005 — transformWithState para deteccao, janela para agregacao

- Status: aceito
- Data: 2026-07-03

## Contexto

O projeto tem dois tipos de computacao com naturezas distintas:

1. **Deteccao de navio no escuro e anomalias** — depende do *historico por embarcacao* e
   de **tempo passando sem evento**: o alerta nasce da ausencia de sinal por um intervalo,
   nao da chegada de uma mensagem. Isso exige estado por chave (MMSI) e um **timer** que
   dispara sozinho quando expira.
2. **Densidade de trafego, aproximacoes de porto, velocidade media por area** — sao
   **agregacoes por intervalo de event-time**: contar/mediar mensagens que caem numa
   janela temporal.

Tratar os dois com a mesma ferramenta e um erro de modelagem: agregacao por janela nao
expressa "n minutos sem evento", e estado arbitrario com timer e complexidade
desnecessaria para uma soma por janela.

## Decisao

Usar a ferramenta certa para cada natureza:

- **`transformWithState` / `transformWithStateInPandas`** (operador stateful de nova
  geracao do Spark 4) para deteccao: um processador stateful por MMSI, com **timer
  nativo** que renova a cada `PositionReport` e dispara o alerta ao expirar sem novo
  sinal, e **TTL** para expurgar estado de embarcacoes inativas.
- **Agregacao por janela de event-time** (`window()` + `groupBy`) com watermark para as
  metricas de densidade/velocidade do gold.

## Alternativas consideradas

- **Tudo em janela:** modelar "escuro" como ausencia de linhas numa janela exige detectar
  o *vazio*, o que agregacao por janela nao emite naturalmente (janela sem dado nao
  produz linha). Gambiarra fragil. Rejeitado para deteccao.
- **Tudo em `transformWithState`:** possivel, mas reimplementar contagem/media por janela
  a mao dentro de estado custom joga fora o operador de janela otimizado do engine e
  aumenta a superficie de bug e de teste. Rejeitado para agregacao.
- **`flatMapGroupsWithState` (API legada):** faz o trabalho stateful, mas o Spark 4
  posiciona `transformWithState` como sucessor (timers nativos, TTL, evolucao de schema do
  estado, State Data Source para teste). Escolher o operador de nova geracao e tambem o
  melhor argumento de atualidade tecnica. Rejeitado em favor de `transformWithState`.

## Consequencias

- (+) Cada problema modelado com a primitiva que o expressa diretamente -> codigo mais
  claro e testavel.
- (+) O timer nativo resolve o padrao de heartbeat/ausencia sem relogio externo nem
  micro-batch de sondagem.
- (+) O **State Data Source** do Spark 4 permite ler o estado como DataFrame em teste
  unitario, alinhado a cultura de testes do projeto e ao dominio puro
  ([ADR 0009](0009-hexagonal-sobre-spark.md)).
- (-) `transformWithState` e operador recente: menos material de comunidade e algumas
  arestas de API. Aceitavel — a fundamentacao vem da documentacao oficial do Spark 4.x.
- (-) Dois paradigmas de estado no mesmo pipeline (timer stateful + janela com watermark)
  aumentam a carga cognitiva. Mitigado pela separacao clara de responsabilidades entre as
  camadas silver (deteccao) e gold (agregacao).
