# Tasks — 0001-ingestion-adapter

- [x] `domain/ais.py`, `domain/coverage.py` (value objects, 100% testado sem infra)
- [x] `application/aisstream_codec.py` + testes
- [x] `application/backoff.py` (`BackoffPolicy`) + testes
- [x] `application/ingestion_ports.py` (ports)
- [x] `application/ingestion.py` (`ingest_raw_message`, `run_ingestion_loop`) + testes
- [x] `adapters/aisstream_client.py` (cliente WebSocket real)
- [x] `adapters/kafka_publisher.py` (`KafkaAisEventPublisher`)
- [x] `composition/ingestion.py::main()` cableado via env vars
- [x] Definition of Done (ruff, mypy --strict, pytest, lint-imports)
- [x] Validar contra a aisstream.io real — 2026-07-30, confirmado via
      `kafka-console-consumer` no topico `ais.raw` (mensagens reais da Baia de
      Guanabara/RJ)
