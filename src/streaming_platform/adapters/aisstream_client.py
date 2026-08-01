"""Cliente WebSocket da aisstream.io (ADR 0001).

Responsabilidade unica: manter uma conexao e expor as mensagens cruas recebidas como
dicts. Nao decide reconexao (isso e `application.ingestion.run_ingestion_loop`) nem
parseia para o dominio (isso e `application.aisstream_codec`) — cada peca faz uma coisa.

Formato de assinatura documentado em https://aisstream.io/documentation: APIKey
obrigatoria, BoundingBoxes obrigatoria (lista de retangulos, cada um como par de
cantos [[minLat, minLon], [maxLat, maxLon]]).
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from websockets.asyncio.client import connect

from streaming_platform.domain.coverage import BoundingBox

_DEFAULT_URI = "wss://stream.aisstream.io/v0/stream"

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class AisStreamSubscription:
    api_key: str
    bounding_box: BoundingBox
    uri: str = _DEFAULT_URI

    def __post_init__(self) -> None:
        if not self.api_key:
            raise ValueError("api_key nao pode ser vazio")

    def to_payload(self) -> dict[str, Any]:
        box = self.bounding_box
        return {
            "APIKey": self.api_key,
            "BoundingBoxes": [
                [[box.min_latitude, box.min_longitude], [box.max_latitude, box.max_longitude]]
            ],
            "FilterMessageTypes": ["PositionReport", "ShipStaticData"],
        }


async def stream_messages(subscription: AisStreamSubscription) -> AsyncIterator[dict[str, Any]]:
    """Abre uma conexao, assina e itera as mensagens recebidas ate a conexao cair.

    Propaga `websockets.exceptions.ConnectionClosed` (ou outro erro de rede) para o
    chamador quando a conexao encerra — a reconexao e responsabilidade de quem itera.
    """
    async with connect(subscription.uri) as websocket:
        logger.info("conectado a %s", subscription.uri)
        await websocket.send(json.dumps(subscription.to_payload()))
        logger.info("assinatura enviada (bounding_box=%s)", subscription.bounding_box)
        async for raw_text in websocket:
            yield json.loads(raw_text)
