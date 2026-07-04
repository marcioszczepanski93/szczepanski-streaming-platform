"""Testes do caso de uso de ingestao: parse->publicacao e o loop de reconexao.

Sem infra real: `message_source` e `publisher` sao fakes estruturais; `asyncio.sleep` e
mockado para o teste do backoff nao esperar de verdade.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from streaming_platform.application.aisstream_codec import AisParseError
from streaming_platform.application.backoff import BackoffPolicy
from streaming_platform.application.ingestion import ingest_raw_message, run_ingestion_loop
from streaming_platform.domain.ais import PositionReport, VesselIdentity

from .test_aisstream_codec import POSITION_REPORT_ENVELOPE, SHIP_STATIC_DATA_ENVELOPE


@dataclass
class FakePublisher:
    """Implementa `AisEventPublisher` por tipagem estrutural, sem herdar do Protocol."""

    positions: list[PositionReport] = field(default_factory=list)
    identities: list[VesselIdentity] = field(default_factory=list)

    def publish_position(self, report: PositionReport) -> None:
        self.positions.append(report)

    def publish_identity(self, identity: VesselIdentity) -> None:
        self.identities.append(identity)


class TestIngestRawMessage:
    def test_position_report_e_publicada(self) -> None:
        publisher = FakePublisher()

        ingest_raw_message(POSITION_REPORT_ENVELOPE, publisher)

        assert len(publisher.positions) == 1
        assert publisher.positions[0].mmsi.value == 211234560
        assert publisher.identities == []

    def test_ship_static_data_e_publicada(self) -> None:
        publisher = FakePublisher()

        ingest_raw_message(SHIP_STATIC_DATA_ENVELOPE, publisher)

        assert len(publisher.identities) == 1
        assert publisher.positions == []

    def test_tipo_nao_suportado_e_ignorado(self) -> None:
        publisher = FakePublisher()

        ingest_raw_message({"MessageType": "SARAircraftPosition"}, publisher)

        assert publisher.positions == []
        assert publisher.identities == []

    def test_mensagem_malformada_propaga_ais_parse_error(self) -> None:
        publisher = FakePublisher()

        with pytest.raises(AisParseError):
            ingest_raw_message({}, publisher)


class TestRunIngestionLoop:
    async def test_reconecta_apos_falha_com_backoff_e_para_no_cancelamento(self) -> None:
        publisher = FakePublisher()
        backoff = BackoffPolicy(base_seconds=1.0, max_seconds=60.0)
        calls = 0

        async def message_source() -> AsyncIterator[dict[str, Any]]:
            nonlocal calls
            calls += 1
            if calls == 1:
                yield POSITION_REPORT_ENVELOPE
                raise RuntimeError("conexao caiu")
            raise asyncio.CancelledError

        with (
            patch(
                "streaming_platform.application.ingestion.asyncio.sleep", new=AsyncMock()
            ) as sleep,
            pytest.raises(asyncio.CancelledError),
        ):
            await run_ingestion_loop(message_source, publisher, backoff)

        assert calls == 2
        assert len(publisher.positions) == 1
        sleep.assert_awaited_once_with(1.0)

    async def test_mensagem_malformada_nao_interrompe_o_loop(self) -> None:
        publisher = FakePublisher()
        backoff = BackoffPolicy(base_seconds=1.0, max_seconds=60.0)
        calls = 0

        async def message_source() -> AsyncIterator[dict[str, Any]]:
            nonlocal calls
            calls += 1
            if calls == 1:
                yield {"MessageType": "PositionReport"}  # malformada: sem MetaData/Message
                yield POSITION_REPORT_ENVELOPE
                return
            raise asyncio.CancelledError

        with (
            patch("streaming_platform.application.ingestion.asyncio.sleep", new=AsyncMock()),
            pytest.raises(asyncio.CancelledError),
        ):
            await run_ingestion_loop(message_source, publisher, backoff)

        assert len(publisher.positions) == 1

    async def test_qualquer_mensagem_recebida_reseta_o_backoff_mesmo_malformada(self) -> None:
        """Regressao: uma mensagem malformada prova que a conexao esta viva e deve
        resetar `attempt`, senao o backoff da proxima queda real usa uma tentativa
        obsoleta em vez de recomecar do zero."""
        publisher = FakePublisher()
        backoff = BackoffPolicy(base_seconds=1.0, max_seconds=60.0)
        calls = 0

        async def message_source() -> AsyncIterator[dict[str, Any]]:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("primeira queda")
            if calls == 2:
                yield {"MessageType": "PositionReport"}  # malformada, mas prova de vida
                raise RuntimeError("segunda queda")
            raise asyncio.CancelledError

        with (
            patch(
                "streaming_platform.application.ingestion.asyncio.sleep", new=AsyncMock()
            ) as sleep,
            pytest.raises(asyncio.CancelledError),
        ):
            await run_ingestion_loop(message_source, publisher, backoff)

        assert [call.args[0] for call in sleep.await_args_list] == [1.0, 1.0]
