"""Caso de uso de ingestao: consumir mensagens cruas, parsear e publicar, com reconexao.

So depende de `domain`, do codec puro (`aisstream_codec`) e dos ports
(`ingestion_ports`) — nenhuma lib de infra. A fonte de mensagens (`AisMessageSource`) e
o publisher concreto sao injetados pela composition root (ADR 0009).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping

from streaming_platform.application.aisstream_codec import (
    AisParseError,
    is_supported,
    message_type,
    parse_position_report,
    parse_ship_static_data,
)
from streaming_platform.application.backoff import BackoffPolicy
from streaming_platform.application.ingestion_ports import AisEventPublisher, AisMessageSource

logger = logging.getLogger(__name__)


def ingest_raw_message(raw: Mapping[str, object], publisher: AisEventPublisher) -> None:
    """Processa uma mensagem crua da aisstream.io, publicando-a se for de tipo suportado."""
    type_name = message_type(raw)
    if not is_supported(type_name):
        return
    if type_name == "PositionReport":
        publisher.publish_position(parse_position_report(raw))
    elif type_name == "ShipStaticData":
        publisher.publish_identity(parse_ship_static_data(raw))


async def run_ingestion_loop(
    message_source: AisMessageSource,
    publisher: AisEventPublisher,
    backoff: BackoffPolicy,
) -> None:
    """Consome `message_source` ate a conexao cair, reconecta com backoff — para sempre.

    Mensagem malformada e logada e descartada (dead-letter da ingestao), sem interromper
    o loop. Qualquer outra falha (conexao perdida, erro de rede) aciona o backoff antes
    de tentar de novo (ADR 0001).
    """
    attempt = 0
    while True:
        logger.info("conectando a fonte de mensagens AIS (tentativa %d)", attempt)
        received = 0
        try:
            async for raw in message_source():
                # Reseta ao receber qualquer mensagem (prova de conexao viva), nao so ao
                # parsear com sucesso — senao uma sequencia de mensagens malformadas
                # deixaria o backoff crescendo com base em tentativas ja resolvidas.
                attempt = 0
                received += 1
                if received == 1:
                    logger.info("primeira mensagem recebida da fonte AIS")
                elif received % 100 == 0:
                    logger.info("%d mensagens recebidas nesta conexao", received)
                try:
                    ingest_raw_message(raw, publisher)
                except AisParseError:
                    logger.warning("mensagem aisstream malformada, descartada", exc_info=True)
                    continue
        except asyncio.CancelledError:
            raise
        except Exception:
            delay = backoff.delay_for(attempt)
            logger.warning("conexao aisstream perdida, reconectando em %.1fs", delay, exc_info=True)
            await asyncio.sleep(delay)
            attempt += 1
