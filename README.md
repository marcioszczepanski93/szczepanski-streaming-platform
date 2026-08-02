# szczepanski-streaming-platform

Processamento AIS em tempo real que detecta embarcacoes **"no escuro"** — que desligam o
transponder AIS — na costa brasileira. Terceiro pilar de um ecossistema open-source de
engenharia de dados, ao lado de orquestracao batch (`szczepanski-data-platform`) e
engenharia analitica (`szczepanski-dbt-platform`).

O desafio central nao e detectar ausencia ingenua de sinal, e **distinguir uma lacuna
suspeita** (navio navegando em zona de boa cobertura que subitamente silencia) **de uma
lacuna legitima** (saida da cobertura terrestre).

## Arquitetura

```
WebSocket (aisstream.io) -> Kafka (KRaft, chave=MMSI) -> Spark Structured Streaming 4.x
  Bronze (Iceberg)  schema enforcement + dead-letter
  Silver (Iceberg)  dedup + watermark + enriquecimento estatico
  Gold   (Iceberg)  agregacoes por janela (densidade/velocidade por zona)
  Stateful (transformWithState)  navio no escuro + anomalias
Sinks: Iceberg no MinIO (lakehouse)  +  PostgreSQL (estado corrente + alertas)
Consumo: dbt sobre o gold | Airflow (manutencao/backfill) | FastAPI + mapa
```

Reconciliacao **Kappa** (o stream e a fonte da verdade; reprocessamento por replay),
formato de tabela **Iceberg**, arquitetura **hexagonal** (dominio de deteccao puro e
testavel; Spark/Kafka/Iceberg/WebSocket como adapters).

## Documentacao


- [`docs/adr/`](docs/adr/) — decisoes de arquitetura (Kappa, Iceberg, heuristica de escuro,
  exactly-once, hexagonal sobre Spark, ...).

## Desenvolvimento

Requer Python 3.12, [uv](https://docs.astral.sh/uv/) e Docker.

```bash
uv sync --extra dev          # instalar dependencias
cp .env.example .env         # preencher AISSTREAM_API_KEY e demais segredos

# Qualidade (Definition of Done)
uv run ruff check . && uv run ruff format --check .
uv run mypy .                # --strict
uv run lint-imports          # regra de dependencia hexagonal
uv run pytest                # testes de dominio (sem infra)

# Stack local
docker compose up -d         # Kafka KRaft, Spark (master + 2 workers), MinIO, PostgreSQL
```

## Estado

Ingestao (WebSocket -> Kafka), o pipeline Spark completo (bronze/silver/gold) e
os marts dbt sobre o gold implementados e testados. Deteccao stateful de navio
no escuro e sink PostgreSQL em andamento — ver
[`.claude/specs/README.md`](.claude/specs/README.md) para o status por fatia e
o roadmap das proximas fases (Airflow, FastAPI + mapa).
