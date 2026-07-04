"""Traducao pura do envelope de mensagem da aisstream.io para os value objects do dominio.

Formato documentado em https://aisstream.io/documentation: envelope
`{"MessageType": ..., "MetaData": {...}, "Message": {<MessageType>: {...}}}`. So
`PositionReport` e `ShipStaticData` sao relevantes (ADR 0007); outros tipos (incidentes,
SAR) sao ignorados nesta fase.

Vive em `application`, nao em `adapters`: nao ha I/O nem lib de infra aqui, so
transformacao de dict em value object — a mesma razao pela qual `application` pode
depender disto sem violar a regra hexagonal (ADR 0009).

Mensagem malformada ou tipo nao suportado -> `AisParseError`, tratada pelo chamador como
dead-letter (nao derruba a ingestao).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any

from streaming_platform.domain.ais import (
    Coordinate,
    Mmsi,
    NavigationStatus,
    PositionReport,
    VesselIdentity,
)

_SUPPORTED_MESSAGE_TYPES = frozenset({"PositionReport", "ShipStaticData"})


class AisParseError(Exception):
    """Mensagem da aisstream.io malformada ou de tipo nao suportado nesta fase."""


def parse_position_report(raw: Mapping[str, Any]) -> PositionReport:
    """Converte um envelope `PositionReport` da aisstream.io em value object puro."""
    try:
        meta = raw["MetaData"]
        body = raw["Message"]["PositionReport"]
        return PositionReport(
            mmsi=Mmsi(int(meta["MMSI"])),
            coordinate=Coordinate(
                latitude=float(body["Latitude"]),
                longitude=float(body["Longitude"]),
            ),
            speed_over_ground=float(body["Sog"]),
            course_over_ground=_parse_course_over_ground(body["Cog"]),
            nav_status=NavigationStatus(int(body["NavigationalStatus"])),
            timestamp=_parse_timestamp(meta["time_utc"]),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise AisParseError(f"PositionReport malformado: {exc}") from exc


def parse_ship_static_data(raw: Mapping[str, Any]) -> VesselIdentity:
    """Converte um envelope `ShipStaticData` da aisstream.io em value object puro."""
    try:
        meta = raw["MetaData"]
        body = raw["Message"]["ShipStaticData"]
        imo = int(body["ImoNumber"]) if body.get("ImoNumber") else None
        name = str(body["Name"]).strip() or None if body.get("Name") else None
        ship_type = int(body["Type"]) if body.get("Type") is not None else None
        return VesselIdentity(
            mmsi=Mmsi(int(meta["MMSI"])),
            imo=imo,
            name=name,
            ship_type=ship_type,
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise AisParseError(f"ShipStaticData malformado: {exc}") from exc


def message_type(raw: Mapping[str, Any]) -> str:
    """Tipo da mensagem, para o chamador decidir qual parser aplicar."""
    try:
        return str(raw["MessageType"])
    except (KeyError, TypeError) as exc:
        raise AisParseError(f"MessageType ausente: {exc}") from exc


def is_supported(type_name: str) -> bool:
    return type_name in _SUPPORTED_MESSAGE_TYPES


def _parse_course_over_ground(value: Any) -> float | None:
    # 360.0 e o sentinela AIS para "rumo indisponivel", nao um angulo real — ver
    # domain.ais.PositionReport.course_over_ground.
    cog = float(value)
    return None if cog == 360.0 else cog


def _parse_timestamp(value: str) -> datetime:
    # Formato documentado: "2006-01-02 15:04:05.999999999 +0000 UTC" — nanosegundos
    # (9 digitos), enquanto %f do strptime aceita no maximo microssegundos (6 digitos).
    try:
        head, _, _tz = value.partition(" +")
        date_part, _, fractional = head.partition(".")
        return datetime.strptime(f"{date_part}.{fractional[:6]}", "%Y-%m-%d %H:%M:%S.%f")
    except ValueError as exc:
        raise AisParseError(f"time_utc invalido: {value!r}") from exc
