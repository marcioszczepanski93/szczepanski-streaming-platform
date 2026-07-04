"""Testes do payload de assinatura da aisstream.io. A conexao real e integration."""

from __future__ import annotations

import pytest

from streaming_platform.adapters.aisstream_client import AisStreamSubscription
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
