# Plan — 0001-ingestion-adapter

> Reconstruido retroativamente a partir do status consolidado (hoje em
> `.claude/specs/README.md` e `project_working_tree_state` na memoria) e do
> codigo existente — esta fatia foi implementada antes da convencao de
> `plan.md` por fatia existir.

## Decisoes de design

- **`aisstream_codec.py` em `application/`, nao em `adapters/`**: parser puro do
  envelope JSON -> value objects de dominio, sem import de lib de infra;
  `run_ingestion_loop` (use case) precisa dele sem violar a regra hexagonal
  (`application` nao pode depender de `adapters`).
- **`course_over_ground: float | None`**: AIS usa `360.0` como sentinela de "rumo
  indisponivel", nao um angulo real; o codec traduz o sentinela para `None` antes de
  construir o value object.
- **Backoff exponencial deterministico** (`application/backoff.py`,
  `BackoffPolicy`) — testavel sem tempo real (sem `sleep` em teste).
- **Ports** (`application/ingestion_ports.py`): `AisEventPublisher`,
  `AisMessageSource` — `Protocol`, permitindo teste do use case sem WebSocket nem
  Kafka reais.
- **`KafkaAisEventPublisher`** (`adapters/kafka_publisher.py`) isola backpressure
  fazendo retry com `poll()` quando a fila local do producer Kafka enche, em vez de
  bloquear indefinidamente ou derrubar a conexao aisstream.

## Arquivos

- `domain/ais.py` — `Mmsi`, `Coordinate`, `NavigationStatus`, `PositionReport`, `VesselIdentity`
- `domain/coverage.py` — `BoundingBox`
- `application/aisstream_codec.py` — parser do envelope aisstream
- `application/backoff.py` — `BackoffPolicy`
- `application/ingestion_ports.py` — `AisEventPublisher`, `AisMessageSource`
- `application/ingestion.py` — `ingest_raw_message`, `run_ingestion_loop`
- `adapters/aisstream_client.py` — cliente WebSocket real (`websockets.asyncio.client`)
- `adapters/kafka_publisher.py` — `KafkaAisEventPublisher`
- `composition/ingestion.py` — `main()`, wiring a partir de env vars

## Verificacao

- `uv run pytest tests/domain tests/application -q` — verde, sem infra.
- `uv run mypy --strict .` / `uv run ruff check .` / `ruff format .` — sem erro.
- `uv run lint-imports` — regra hexagonal intacta.
- Pendente: rodar `uv run python -m streaming_platform.composition.ingestion` contra
  a aisstream.io real com `AISSTREAM_API_KEY` valida (ver `tasks.md`).
