"""Traducao pura do valor JSON do topico Kafka `ais.raw` para o DTO de armazenamento bronze.

O wire format e produzido por `adapters.kafka_publisher` (`dataclasses.asdict` + campo
"kind"): reconstruir os value objects de dominio aqui e o "schema enforcement por tipo de
mensagem AIS" da camada bronze (spec.md secao 6) — campo ausente ou malformado vira
`BronzeParseError`, tratado pelo chamador (`composition.pipeline`) como dead-letter.

`BronzeRecord` nao e um objeto de dominio: e a forma de armazenamento da tabela Iceberg
`local.bronze.ais_raw`. O `payload` guarda o JSON cru recebido (decomposicao em colunas
tipadas fica para a silver). Zero import de pyspark aqui (ADR 0009).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from streaming_platform.domain.ais import (
    Coordinate,
    Mmsi,
    NavigationStatus,
    PositionReport,
    VesselIdentity,
)

_SUPPORTED_KINDS = frozenset({"PositionReport", "VesselIdentity"})


class BronzeParseError(Exception):
    """Payload do topico ais.raw malformado ou de kind nao suportado nesta fase."""


@dataclass(frozen=True, slots=True)
class BronzeRecord:
    """DTO de armazenamento bronze: `kind`/`mmsi` validados, `payload` cru preservado."""

    kind: str
    mmsi: int
    event_timestamp: datetime | None
    payload: str


def parse_kafka_value(raw_bytes: bytes) -> BronzeRecord:
    """Decodifica o valor bruto do Kafka (JSON UTF-8) e valida contra o schema do `kind`."""
    try:
        raw = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BronzeParseError(f"valor Kafka nao e JSON UTF-8 valido: {exc}") from exc
    return parse_bronze_record(raw)


def parse_bronze_record(raw: Mapping[str, Any]) -> BronzeRecord:
    """Valida um payload ja decodificado contra o schema do seu `kind`."""
    try:
        kind = raw["kind"]
    except (KeyError, TypeError) as exc:
        raise BronzeParseError(f"campo 'kind' ausente: {exc}") from exc

    if kind not in _SUPPORTED_KINDS:
        raise BronzeParseError(f"kind nao suportado: {kind!r}")

    try:
        if kind == "PositionReport":
            position = parse_position_report(raw)
            return BronzeRecord(
                kind="PositionReport",
                mmsi=position.mmsi.value,
                event_timestamp=position.timestamp,
                payload=json.dumps(raw),
            )
        identity = parse_vessel_identity(raw)
        return BronzeRecord(
            kind="VesselIdentity",
            mmsi=identity.mmsi.value,
            event_timestamp=None,
            payload=json.dumps(raw),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise BronzeParseError(f"{kind} malformado: {exc}") from exc


def parse_position_report(raw: Mapping[str, Any]) -> PositionReport:
    """Reconstroi o `PositionReport` completo do wire Kafka (nao so o `BronzeRecord`
    truncado) — reaproveitado pela silver para decodificar o payload bronze de volta a
    value object de dominio.
    """
    coordinate_raw = raw["coordinate"]
    course_over_ground = raw["course_over_ground"]
    return PositionReport(
        mmsi=Mmsi(int(raw["mmsi"]["value"])),
        coordinate=Coordinate(
            latitude=float(coordinate_raw["latitude"]),
            longitude=float(coordinate_raw["longitude"]),
        ),
        speed_over_ground=float(raw["speed_over_ground"]),
        course_over_ground=float(course_over_ground) if course_over_ground is not None else None,
        nav_status=NavigationStatus(int(raw["nav_status"]["code"])),
        timestamp=datetime.fromisoformat(raw["timestamp"]),
    )


def parse_vessel_identity(raw: Mapping[str, Any]) -> VesselIdentity:
    """Reconstroi a `VesselIdentity` completa do wire Kafka — mesma razao de
    `parse_position_report`.
    """
    imo = raw["imo"]
    name = raw["name"]
    ship_type = raw["ship_type"]
    return VesselIdentity(
        mmsi=Mmsi(int(raw["mmsi"]["value"])),
        imo=int(imo) if imo is not None else None,
        name=str(name) if name is not None else None,
        ship_type=int(ship_type) if ship_type is not None else None,
    )
