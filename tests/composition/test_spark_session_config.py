"""Teste de configuracao da SparkSession/catalogo Iceberg contra o Spark real. Marcado
`integration` (nao roda no loop rapido) mas nao precisa de Kafka/Postgres, so do
catalogo Iceberg configurado.

`cache-enabled` do catalogo Iceberg e `True` por padrao (producao continua): micro-batches
sucessivos reutilizam metadata do catalogo em vez de recarrega-la do MinIO a cada trigger.
Os testes de integracao do pipeline passam `cache_enabled=False` explicitamente porque
reaproveitam a mesma SparkSession (via `getOrCreate()`) tanto para escrever quanto para
ler logo em seguida — cache ligado poderia mascarar o commit mais recente nesse cenario.
"""

from __future__ import annotations

import pytest

from streaming_platform.composition.pipeline import _build_spark_session

pytestmark = pytest.mark.integration


def test_cache_habilitado_por_padrao() -> None:
    spark = _build_spark_session()
    catalog_name = spark.conf.get("spark.sql.catalog.local")
    assert catalog_name == "org.apache.iceberg.spark.SparkCatalog"
    assert spark.conf.get("spark.sql.catalog.local.cache-enabled") == "true"


def test_cache_desabilitado_quando_pedido_explicitamente() -> None:
    spark = _build_spark_session(cache_enabled=False)
    assert spark.conf.get("spark.sql.catalog.local.cache-enabled") == "false"
