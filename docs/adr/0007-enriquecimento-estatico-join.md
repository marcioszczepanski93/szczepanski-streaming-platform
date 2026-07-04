# 0007 — Enriquecimento estatico via join stream-static stateful

- Status: aceito
- Data: 2026-07-03

## Contexto

O AIS separa duas mensagens com ciclos de vida diferentes:

- **`PositionReport`** (dinamica): lat/lon, SOG, COG, status de navegacao. Chega a cada
  poucos segundos.
- **`ShipStaticData`** (estatica): MMSI, IMO, nome, tipo de embarcacao, dimensoes,
  destino, ETA. Chega com pouca frequencia (a cada varios minutos) e **pode chegar depois**
  das primeiras posicoes daquele MMSI — ou nao chegar durante a sessao.

O silver precisa **enriquecer a posicao com a identidade** (para derivar tipo de
embarcacao — pesca/tanque/carga — e exibir nome no mapa). O problema e a **chegada
assincrona**: quando a primeira posicao de um MMSI e processada, a estatica pode ainda nao
ter sido vista. Um join ingenuo perderia identidade em toda posicao que anteceda a
estatica.

## Decisao

Tratar a estatica como **estado mantido por MMSI** e fazer o enriquecimento como join
stream-static *stateful*, nao como join stream-stream por janela nem como broadcast de
tabela imutavel.

- A `ShipStaticData` alimenta e **atualiza** um estado por MMSI (a identidade mais recente
  conhecida daquele navio), com TTL para expurgar navios inativos.
- Cada `PositionReport` e enriquecida com a identidade corrente daquele MMSI no estado.
- **Posicao sem estatica ainda conhecida** nao e descartada: e emitida com os campos de
  identidade nulos/`unknown` e reconciliada naturalmente quando a estatica chegar (as
  posicoes seguintes ja saem enriquecidas). O modelo Kappa
  ([ADR 0003](0003-kappa-em-vez-de-lambda.md)) permite, se necessario, reprocessar do
  bronze para preencher retroativamente.

## Alternativas consideradas

- **Join stream-stream com watermark nas duas pontas:** modela a assincronia, mas exige
  bufferizar posicoes esperando a estatica dentro da janela de watermark; estatica que
  chega alem da janela e perdida, e a estatica muda raramente (nao ha porque limita-la a
  uma janela). Semanticamente errado para "ultima identidade conhecida". Rejeitado.
- **Tabela estatica broadcast (join stream-static classico) recarregada periodicamente:**
  simples, mas trata a identidade como snapshot externo, nao como algo que chega pelo
  proprio stream em tempo real; perde atualizacoes entre recargas e nao expressa a chegada
  assincrona. Rejeitado como mecanismo primario.
- **Descartar posicao sem estatica:** simplifica o join, mas joga fora posicoes validas (e
  justamente as iniciais de cada navio) e pode omitir um navio que nunca emitiu estatica na
  sessao. Inaceitavel para vigilancia. Rejeitado.

## Consequencias

- (+) Identidade tratada como "ultimo valor conhecido por MMSI" — a semantica correta para
  dado estatico que chega assincrono e raramente muda.
- (+) Nenhuma posicao e perdida por ordem de chegada; o enriquecimento converge conforme a
  estatica aparece.
- (+) Reaproveita a mesma primitiva stateful por MMSI da deteccao
  ([ADR 0005](0005-transformwithstate-vs-janela.md)) — um so modelo mental de estado por
  embarcacao.
- (-) Posicoes anteriores a primeira estatica saem com identidade parcial; consumidores do
  silver precisam tolerar `unknown`. Documentado no contrato do silver.
- (-) Estado de identidade cresce com o numero de MMSIs vistos; controlado por TTL, ao
  custo de reenriquecer um navio que reaparece apos expirar o estado.
