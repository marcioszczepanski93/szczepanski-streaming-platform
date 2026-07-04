# 0002 — Bounding box na costa brasileira

- Status: aceito
- Data: 2026-07-03

## Contexto

A assinatura da aisstream.io exige ao menos uma **BoundingBox**. O firehose global gira
em ~300 msg/s — volume que, alem de estressar a maquina de desenvolvimento (desktop,
zero-custo), inclui vastas regioes de mar aberto onde a cobertura AIS terrestre e fraca.
A heuristica de "navio no escuro" ([ADR 0006](0006-heuristica-navio-no-escuro.md)) so e
confiavel onde a cobertura e boa: em mar aberto, uma lacuna de sinal e o esperado, nao um
indicio.

## Decisao

Iniciar com **bounding box na costa brasileira / Atlantico Sul**.

- Reduz o volume a um patamar tratavel em desktop, coerente com a viabilidade de hardware
  do ecossistema.
- Concentra a captura em **zona de boa cobertura terrestre**, onde a distincao entre
  lacuna suspeita e lacuna de cobertura e valida — condicao para a heuristica ter
  credibilidade.
- A bounding box e **configuracao**, nao codigo: expandir para escala global e mudar um
  parametro, o que preserva o argumento de escalabilidade e distribuicao.

## Alternativas consideradas

- **Firehose global**: maximo realismo de volume e melhor argumento de distribuicao, mas
  inviavel em desktop e diluido por zonas sem cobertura onde a heuristica nao se aplica.
  Fica como evolucao (justifica escalar o cluster).
- **Rota especifica de alto trafego (ex.: Canal da Mancha)**: volume denso e previsivel,
  mas sem conexao com uma narrativa propria e sem o vies geopolitico (pesca ilegal,
  sancoes) que da relevancia ao caso.

## Consequencias

- (+) Volume gerenciavel em maquina pessoal, sem simular dado.
- (+) Zona de boa cobertura -> heuristica de escuro defensavel.
- (+) Expansao para global e so parametro -> escalabilidade demonstravel sem reescrita.
- (-) Menos volume que o firehose global reduz o estresse de backpressure real. Mitigado:
  o mecanismo de isolamento de backpressure ([ADR 0001](0001-kafka-entre-websocket-e-spark.md))
  existe independentemente do volume e e testavel elevando a bounding box.
