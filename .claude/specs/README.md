# Specs (SDD)

Cada fatia de trabalho concreta vira uma pasta `NNNN-nome-curto/` com tres
arquivos:

- `spec.md` — **o que** e **por que** (requisitos, criterios de aceite, fora de
  escopo). Escrito antes ou junto do `plan.md`.
- `plan.md` — **como** (decisoes de design, arquivos a criar/modificar, ordem de
  execucao, verificacao).
- `tasks.md` — checklist executavel, marcado conforme o trabalho avanca.

Este diretorio e `docs/adr/` sao a fonte da verdade do projeto (`spec.md` na raiz
e o design doc foram descontinuados em 2026-07-27 — o conteudo deles foi
migrado para as specs por fatia, para `docs/adr/` e para este arquivo). `README.md`
na raiz do repo traz a visao de produto resumida para quem chega de fora.
`docs/adr/` registra decisoes **estruturais** (que atravessam mais de uma spec).
Uma spec aqui referencia ambos, nunca duplica o conteudo.

## Vocabulario de status

Toda spec usa uma destas quatro palavras como status (no topo do `spec.md` e na
tabela abaixo) — texto livre de contexto pode vir depois, mas a palavra-chave e
sempre uma destas:

- **planejada** — spec escrita (`spec.md`/`plan.md`/`tasks.md`), implementacao
  ainda nao comecou.
- **em progresso** — pelo menos uma tarefa de `tasks.md` concluida, nem todas.
- **concluida** — todas as tarefas de `tasks.md` concluidas e validadas (`/sync-spec-status`
  marca essa transicao, nunca manual).
- **abandonada** — spec descontinuada antes de concluir (mudanca de escopo,
  substituida por outra abordagem). Nao apagar a pasta nem o registro no indice:
  manter como historico. Se outra spec a substituiu, anotar `Substituida por:
  NNNN-nome` na linha de Status do `spec.md`.

Anotacoes de ressalva (pendencia pontual, referencia a commit) vao como texto
livre apos a palavra-chave — nao inventar um quinto status para isso.

## Indice

| Spec | Status | Descricao |
|---|---|---|
| [0001-ingestion-adapter](0001-ingestion-adapter/spec.md) | concluida | WebSocket aisstream.io -> Kafka |
| [0002-pipeline-bronze](0002-pipeline-bronze/spec.md) | concluida | Kafka -> Iceberg bronze (schema enforcement + dead-letter) |
| [0003-pipeline-silver](0003-pipeline-silver/spec.md) | concluida | Dedup + watermark + enriquecimento estatico |
| [0004-pipeline-gold](0004-pipeline-gold/spec.md) | concluida* | Agregacoes por janela/zona |
| [0005-dark-ship-detection](0005-dark-ship-detection/spec.md) | em progresso (commitado `5b836a7`, integration test deprioritizado) | Deteccao stateful de navio no escuro |
| [0006-postgres-sink](0006-postgres-sink/spec.md) | em progresso (commitado `5b836a7`, sink validado; integration test do pipeline deprioritizado) | Sink idempotente PostgreSQL |
| [0007-dbt-gold](0007-dbt-gold/spec.md) | concluida | dbt (staging + mart) sobre `local.gold.traffic_metrics` via DuckDB |

\* pendente metrica "aproximacoes de porto" (fora de escopo, ver spec).

## Roadmap (fases do MVP)

- **MVP (fase 1):** adapter WebSocket -> Kafka -> Spark (bronze/silver) -> detector
  de navio no escuro -> PostgreSQL -> mapa simples. Bounding box costeiro (ADR
  0002). Cobre as specs 0001-0006 acima.
- **Fase 2 — Enriquecimento e analitico:** join estatico completo (ja coberto em
  0003), agregacoes gold completas (0004, exceto aproximacoes de porto), dbt
  sobre o gold.
- **Fase 3 — Detectores adicionais:** geofence, loitering, rendezvous; Airflow
  para compaction/backfill.
- **Fase 4 — Vitrine:** FastAPI + mapa (MapLibre/Leaflet) com navios e alertas ao
  vivo; artigo tecnico.

Fases 2-4 ainda sem spec formal: criar a pasta com `/new-spec` quando o trabalho
comecar, nao antes (evita abstracao especulativa).

## Quando criar uma spec nova

Uma fatia de trabalho grande o bastante para ter seu proprio `plan.md`/`tasks.md` —
tipicamente um componente ou camada inteira do pipeline. Mudanca pequena e local
nao precisa de spec propria; segue direto para implementacao com a Definition of
Done do `CLAUDE.md`.

## Quando criar um ADR em vez de (ou alem de) uma spec

Decisao estrutural que atravessa mais de uma spec, ou que outra spec futura vai
precisar conhecer para nao contradizer — vira ADR em `docs/adr/`, referenciado pela
spec. Ver `docs/adr/README.md`.
