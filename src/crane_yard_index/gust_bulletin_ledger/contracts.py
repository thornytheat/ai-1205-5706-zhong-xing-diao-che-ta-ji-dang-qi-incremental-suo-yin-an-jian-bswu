"""Data contracts for weather forecast bulletins, corrections, retractions, and adjudication."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow

BulletinKind = Literal["FORECAST", "CORRECTION", "RETRACTION", "EMERGENCY_STOP", "EMERGENCY_CANCEL"]

#: Bulletin kinds accepted at the safety inspection intake.
BULLETIN_KINDS: tuple[str, ...] = (
    "FORECAST",
    "CORRECTION",
    "RETRACTION",
    "EMERGENCY_STOP",
    "EMERGENCY_CANCEL",
)

#: Kinds that carry a wind-grade forecast and live in the routine forecast lane.
WIND_LANE_KINDS: frozenset[str] = frozenset({"FORECAST", "CORRECTION"})

#: Kinds that void a referenced bulletin in the routine forecast lane.
WIND_VOID_KINDS: frozenset[str] = frozenset({"CORRECTION", "RETRACTION"})

#: Segment states produced by lift-window adjudication.
SEGMENT_SUPPORTED = "SUPPORTED"
SEGMENT_COVERAGE_GAP = "COVERAGE_GAP"
SEGMENT_EMERGENCY_STOP = "EMERGENCY_STOP"

#: Blocking reason codes emitted by the weather gate.
REASON_COVERAGE_GAP = "FORECAST_COVERAGE_GAP"
REASON_WIND_EXCEEDED = "FORECAST_WIND_GRADE_EXCEEDED"
REASON_EMERGENCY_STOP = "EMERGENCY_STOP_ACTIVE"


@dataclass(frozen=True)
class WeatherBulletin:
    """Normalized weather station bulletin with half-open target window [start_ts, end_ts)."""

    bulletin_id: str
    kind: BulletinKind
    station_id: str
    city_code: str
    target_window: ScheduleWindow
    issued_seq: int
    wind_grade: int | None = None
    references: str | None = None
    reason_code: str = ""
    issued_ts: int = 0


@dataclass(frozen=True)
class BulletinRejection:
    """Validation failure record for a malformed bulletin at the safety intake."""

    bulletin_id: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class BulletinIngestResult:
    """Batch intake output: accepted/rejected counts, diagnostics, and new ledger version."""

    batch_id: str
    accepted_count: int
    rejected_count: int
    rejected: tuple[BulletinRejection, ...]
    dangling_references: tuple[str, ...]
    bulletin_version: int
    city_codes: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class ResolvedWindSegment:
    """Elementary half-open segment with one authoritative wind-grade forecast."""

    window: ScheduleWindow
    wind_grade: int
    source_bulletin_id: str
    issued_seq: int


@dataclass(frozen=True)
class EmergencyStopSegment:
    """Elementary half-open segment grounded by one or more active emergency stops."""

    window: ScheduleWindow
    reason_codes: tuple[str, ...]
    source_bulletin_ids: tuple[str, ...]


@dataclass(frozen=True)
class CityForecastSnapshot:
    """Immutable order-independent resolution of all bulletins for one city."""

    city_code: str
    bulletin_version: int
    bulletin_count: int
    wind_segments: tuple[ResolvedWindSegment, ...]
    emergency_segments: tuple[EmergencyStopSegment, ...]
    dangling_references: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class WindSupportSegment:
    """One adjudicated sub-window of a lift: supported, gap, or emergency stop."""

    window: ScheduleWindow
    state: str  # SUPPORTED | COVERAGE_GAP | EMERGENCY_STOP
    wind_grade: int | None
    source_bulletin_id: str | None
    reason_code: str | None


@dataclass(frozen=True)
class LiftWindAdjudication:
    """System ruling on which sub-windows of a lift the current forecasts still support."""

    city_code: str
    req_window: ScheduleWindow
    enforced: bool
    blocked: bool
    reason_codes: tuple[str, ...]
    max_wind_grade: int | None
    segments: tuple[WindSupportSegment, ...]
    bulletin_version: int
