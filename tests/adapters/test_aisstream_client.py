"""Testes do payload de assinatura da aisstream.io. A conexao real e integration."""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from types import TracebackType
from typing import Any, Self
from unittest.mock import patch

import pytest

from streaming_platform.adapters.aisstream_client import AisStreamSubscription, stream_messages
from streaming_platform.domain.coverage import BoundingBox

COASTAL_BOX = BoundingBox(-34.0, -54.0, -5.0, -32.0)


class TestAisStreamSubscription:
    def test_rejeita_api_key_vazia(self) -> None:
        with pytest.raises(ValueError, match="api_key"):
            AisStreamSubscription(api_key="", bounding_box=COASTAL_BOX)

    def test_payload_contem_api_key_e_bounding_box(self) -> None:
        subscription = AisStreamSubscription(api_key="secret", bounding_box=COASTAL_BOX)

        payload = subscription.to_payload()

        assert payload["APIKey"] == "secret"
        assert payload["BoundingBoxes"] == [[[-34.0, -54.0], [-5.0, -32.0]]]
        assert payload["FilterMessageTypes"] == ["PositionReport", "ShipStaticData"]

    def test_usa_endpoint_default_da_aisstream(self) -> None:
        subscription = AisStreamSubscription(api_key="secret", bounding_box=COASTAL_BOX)
        assert subscription.uri == "wss://stream.aisstream.io/v0/stream"


class _FakeWebSocket:
    def __init__(self, messages: list[dict[str, Any]]) -> None:
        self.sent: list[str] = []
        self._messages = messages

    async def send(self, message: str) -> None:
        self.sent.append(message)

    async def __aiter__(self) -> AsyncIterator[str]:
        for message in self._messages:
            yield json.dumps(message)


class _FakeConnect:
    """Fake do context manager assincrono `websockets.asyncio.client.connect`."""

    def __init__(self, messages: list[dict[str, Any]]) -> None:
        self.websocket = _FakeWebSocket(messages)

    def __call__(self, uri: str) -> Self:
        return self

    async def __aenter__(self) -> _FakeWebSocket:
        return self.websocket

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


class TestStreamMessages:
    async def test_envia_assinatura_e_produz_mensagens_recebidas(self) -> None:
        subscription = AisStreamSubscription(api_key="secret", bounding_box=COASTAL_BOX)
        fake_connect = _FakeConnect([{"MessageType": "PositionReport"}])

        with patch("streaming_platform.adapters.aisstream_client.connect", fake_connect):
            received = [message async for message in stream_messages(subscription)]

        assert received == [{"MessageType": "PositionReport"}]
        assert json.loads(fake_connect.websocket.sent[0])["APIKey"] == "secret"

    async def test_loga_conexao_e_assinatura_enviada(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        subscription = AisStreamSubscription(api_key="secret", bounding_box=COASTAL_BOX)
        fake_connect = _FakeConnect([])

        with (
            patch("streaming_platform.adapters.aisstream_client.connect", fake_connect),
            caplog.at_level(logging.INFO),
        ):
            _ = [message async for message in stream_messages(subscription)]

        assert "conectado a" in caplog.text
        assert "assinatura enviada" in caplog.text
