# 0010 — Zona geografica como grade lat/lon arredondada

- Status: aceito
- Data: 2026-07-05

## Contexto

O gold (spec.md §6) precisa agregar por "zona"/"area" geografica: densidade de trafego
por zona e velocidade media por area. Nenhuma ADR ou modulo de dominio define o que e
uma "zona" — o unico conceito geografico existente e `domain.coverage.BoundingBox`
(ADR 0002), que descreve a cobertura AIS inteira (um retangulo unico), nao uma
particao fina do espaco para agregacao.

"Aproximacoes de porto" (a terceira metrica gold do spec.md) exige coordenadas reais de
portos, que o projeto nao possui hoje (nenhum dataset de portos no repo). Fica fora do
escopo desta decisao e da fatia 3 (gold) — tratada como pendencia futura, dependente de
um dataset de portos ainda nao importado.

## Decisao

Zona = celula de uma grade lat/lon com resolucao fixa e configuravel (`ZONE_GRID_DEGREES`,
default `0.1` grau, ~11km no equador, suficiente para distinguir trechos de costa
diferentes sem exigir um dataset externo de geometria).

- `domain/zone.py` define `Zone` (value object: `grid_latitude`, `grid_longitude`) e
  `zone_for(coordinate: Coordinate, grid_degrees: float) -> Zone`, que arredonda a
  coordenada para baixo no multiplo de `grid_degrees` mais proximo (`floor(lat /
  grid_degrees) * grid_degrees`). Determinismo simples, sem geometria de poligono.
- Zona e derivada, nao armazenada como estado: cada linha do gold recalcula a zona a
  partir de `latitude`/`longitude` no momento da agregacao — nao precisa de join nem de
  dataset de referencia.
- `ZONE_GRID_DEGREES` fica configuravel via env var para permitir ajuste de granularidade
  sem redeploy de codigo (grade mais fina = mais zonas, mais estado de agregacao).

## Alternativas consideradas

- **Zona = BoundingBox de cobertura inteira (uma zona so):** mais simples, zero codigo
  novo, mas esvazia o sentido de "densidade por zona" (sempre 1 zona = a costa inteira).
  Rejeitado — nao atende ao contrato do spec.md.
- **Geohash (biblioteca externa):** encoding padrao da industria para grade geografica,
  mas introduz dependencia nova so para um arredondamento que uma grade fixa simples ja
  resolve; geohash tambem tem a peculiaridade de celulas vizinhas poderem ter prefixos
  totalmente diferentes (bordas), o que nao importa aqui pois nao fazemos buffer/vizinhanca.
  Rejeitado por complexidade desproporcional ao problema.
- **Poligonos reais de zonas maritimas (ex: areas de fundeio, canais de acesso a porto):**
  a modelagem correta para "aproximacoes de porto" e futuras metricas mais realistas, mas
  exige um dataset georreferenciado que o projeto nao tem. Fica para quando esse dataset
  for importado — nao bloqueia o gold basico agora.

## Consequencias

- (+) Zero dependencia nova, zero dataset externo — a fatia 3 fica desbloqueada.
- (+) Determinismo trivial de testar (funcao pura `zone_for`, sem infra).
- (-) Grade fixa nao acompanha a forma real da costa/portos — uma zona pode cortar uma
  baia ao meio. Aceitavel para o MVP estrutural; poligonos reais ficam para quando
  houver um dataset de referencia.
- (-) "Aproximacoes de porto" continua fora do escopo ate existir um dataset de portos
  brasileiros importado ao projeto — registrado como pendencia em spec.md §11, nao como
  decisao de design aqui.
