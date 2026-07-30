# Tasks — 0002-pipeline-bronze

- [x] `docker-compose.yml` + `.env.example`: volume `spark-ivy-cache`, `mc-init`, jars Iceberg/hadoop-aws
- [x] `application/bronze_codec.py` + testes unitarios (sem Spark)
- [x] `pipeline.py`: `_build_spark_session` + `_ensure_bronze_tables` (validado contra MinIO real)
- [x] `pipeline.py`: `_process_bronze_batch` + `main()` completo
- [x] Teste de integracao ponta a ponta (`test_pipeline_integration.py`)
- [x] Definition of Done (ruff, mypy --strict, pytest, lint-imports)
- [x] Status marcado `concluido` no índice de specs (`.claude/specs/README.md`)
