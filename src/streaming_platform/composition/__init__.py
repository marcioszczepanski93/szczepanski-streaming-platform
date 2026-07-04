"""Composition root: entrypoints e wiring (ADR 0009).

E a unica camada onde ocorre instanciacao concreta e injecao — cria SparkSession, cablea
sources/sinks e registra o StatefulProcessor. Pode importar todas as demais camadas.
"""
