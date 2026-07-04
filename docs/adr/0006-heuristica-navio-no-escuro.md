# 0006 — Heuristica de navio no escuro

- Status: aceito
- Data: 2026-07-03

## Contexto

O nucleo de dominio do projeto e decidir **o que conta como "navio no escuro"**. A
definicao ingenua — "parou de transmitir por X minutos" — gera falso positivo em massa,
porque ha razoes legitimas e rotineiras para uma lacuna de sinal:

- a embarcacao **saiu da cobertura AIS terrestre** (mar aberto), onde ausencia de sinal e
  o esperado;
- a embarcacao **atracou/fundeou** e reduziu a cadencia de transmissao;
- perda pontual de pacote / recepcao intermitente.

O valor investigativo (pesca ilegal, evasao de sancoes, contrabando) vem de distinguir a
**lacuna suspeita** — navio que estava navegando, em zona de boa cobertura, e subitamente
silencia — da **lacuna de cobertura**. Essa modelagem e o principal argumento tecnico e a
maior fonte de risco de credibilidade se mal feita.

## Decisao

Definir "navio no escuro" como a conjuncao de condicoes, avaliada pelo processador
stateful por MMSI ([ADR 0005](0005-transformwithstate-vs-janela.md)):

1. **Estava navegando ("underway"):** o ultimo `PositionReport` indicava status de
   navegacao *underway* e velocidade (SOG) acima de um limiar de movimento (descarta
   atracado/fundeado/deriva parada).
2. **Em zona de boa cobertura:** a ultima posicao conhecida cai dentro de uma **regiao de
   cobertura AIS terrestre confiavel** (derivada do bounding box costeiro do
   [ADR 0002](0002-bounding-box-costa-brasileira.md)). Fora dessa regiao, nao se alerta —
   a lacuna e presumida de cobertura.
3. **Timer expirou sem novo sinal:** decorrido o intervalo de silencio configurado
   (renovado a cada `PositionReport`), o timer nativo dispara e emite o alerta.

O alerta carrega a ultima posicao/rumo/velocidade conhecidos e o instante do ultimo sinal,
para investigacao. Os limiares (velocidade minima, intervalo de silencio, poligono de
cobertura) sao **configuracao parametrizavel**, nao constantes no codigo, para permitir
calibracao sem redeploy.

## Alternativas consideradas

- **Apenas timeout de silencio (sem condicao de cobertura/underway):** simples, mas gera
  falso positivo sempre que um navio sai da cobertura ou atraca. Rejeitado — destroi a
  credibilidade da deteccao.
- **Modelo probabilistico / ML de propensao a "ir para o escuro":** poderoso, mas exige
  dado rotulado de eventos confirmados (indisponivel), vira caixa-preta dificil de
  defender numa sabatina e antecipa complexidade sem base. Rejeitado no MVP; a heuristica
  transparente e o baseline honesto e a fundacao sobre a qual um modelo poderia vir depois.
- **Cobertura inferida dinamicamente da densidade observada** (em vez de poligono fixo):
  mais adaptativo, mas acopla a deteccao a uma estimativa instavel de cobertura e dificulta
  o teste deterministico. Fica como evolucao; o MVP usa poligono de cobertura configuravel.

## Consequencias

- (+) Minimiza o falso positivo dominante (lacuna de cobertura), que e o que separa uma
  deteccao credivel de um gerador de ruido.
- (+) Heuristica transparente e parametrizavel -> testavel de forma deterministica com o
  State Data Source e defensavel numa sabatina (cada condicao tem justificativa de
  dominio).
- (+) Limiares em configuracao permitem calibrar precisao/recall sem tocar codigo.
- (-) Poligono de cobertura fixo nao acompanha variacao real de cobertura (clima,
  manutencao de estacao). Aceito no MVP; mitigavel depois com cobertura inferida.
- (-) Introduz parametros cuja calibracao inicial e empirica e pode exigir ajuste apos
  observar dado real. Esperado; o objetivo do MVP e o mecanismo correto, nao o limiar
  perfeito.
