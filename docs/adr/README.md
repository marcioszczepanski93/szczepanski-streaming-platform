# Architecture Decision Records

Registro das decisoes de arquitetura do projeto. Cada ADR e imutavel uma vez aceito;
mudanca de rumo entra como um novo ADR que supersede o anterior.

Formato: Contexto -> Decisao -> Alternativas consideradas -> Consequencias
(trade-offs explicitos).

- [0001 — Kafka entre o WebSocket e o Spark](0001-kafka-entre-websocket-e-spark.md)
- [0002 — Bounding box na costa brasileira](0002-bounding-box-costa-brasileira.md)
- [0003 — Kappa em vez de Lambda](0003-kappa-em-vez-de-lambda.md)
- [0004 — Iceberg como formato de tabela do lakehouse](0004-iceberg-como-formato-de-tabela.md)
- [0005 — transformWithState para deteccao, janela para agregacao](0005-transformwithstate-vs-janela.md)
- [0006 — Heuristica de navio no escuro](0006-heuristica-navio-no-escuro.md)
- [0007 — Enriquecimento estatico via join stream-static stateful](0007-enriquecimento-estatico-join.md)
- [0008 — Exactly-once por checkpoint e sink idempotente](0008-exactly-once-checkpoint-sink-idempotente.md)
- [0009 — Hexagonal sobre Spark](0009-hexagonal-sobre-spark.md)
- [0010 — Zona geografica como grade lat/lon arredondada](0010-zona-como-grade-geografica.md)
- [0011 — dbt-duckdb como motor de leitura do gold Iceberg](0011-dbt-duckdb-sobre-iceberg.md)
