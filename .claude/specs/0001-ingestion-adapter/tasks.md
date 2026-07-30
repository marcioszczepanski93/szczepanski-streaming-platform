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
- [ ] Validar contra a aisstream.io real (API key configurada; tentativa em
      2026-07-27 interrompida sem log — investigar conexao vs. bounding box
      restritivo vs. throughput baixo; proxima tentativa com timeout maior)
