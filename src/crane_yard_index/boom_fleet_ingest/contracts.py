"""Explicit data contracts for heavy crane fleet incremental schedule ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

CraneType = Literal["all_terrain", "crawler", "tower", "truck"]
ScheduleStatus = Literal["AVAILABLE", "DISPATCH_LOCKED", "MAINTENANCE", "GROUNDED"]


@dataclass(frozen=True)
class ScheduleWindow:
    """Half-open availability or lock interval [start_ts, end_ts) in epoch seconds."""

    start_ts: int
    end_ts: int

    def duration_seconds(self) -> int:
        return max(0, self.end_ts - self.start_ts)

    def overlaps(self, other: ScheduleWindow) -> bool:
        return self.start_ts < other.end_ts and other.start_ts < self.end_ts

    def contains(self, other: ScheduleWindow) -> bool:
        return self.start_ts <= other.start_ts and other.end_ts <= self.end_ts


@dataclass(frozen=True)
class CraneEvent:
    """Normalized heavy crane schedule delta event from yard telemetry."""

    event_id: str
    seq_id: int
    crane_id: str
    crane_type: CraneType
    city_code: str
    yard_lat: float
    yard_lon: float
    rated_tonnage_t: float
    main_boom_m: float
    luffing_jib_m: float
    load_chart: tuple[tuple[float, float], ...]
    attachments: str
    window: ScheduleWindow
    status: ScheduleStatus
    priority: int
    event_ts: int
    lmi_cert_expiry_ts: int
    max_wind_grade: int
    exposure_pos: int = 1


@dataclass(frozen=True)
class ResolvedScheduleSlice:
    """Conflict-free half-open schedule slice after deterministic priority resolution."""

    crane_id: str
    window: ScheduleWindow
    status: ScheduleStatus
    winning_event_id: str
    winning_priority: int
    crane_snapshot: CraneEvent


@dataclass(frozen=True)
class IngestConflict:
    """Diagnostic record emitted when overlapping events trigger priority arbitration."""

    crane_id: str
    winner_event_id: str
    loser_event_id: str
    overlap_window: ScheduleWindow
    winner_priority: int
    loser_priority: int
    reason_code: str


@dataclass(frozen=True)
class RejectedEvent:
    """Validation failure record for malformed or degenerate crane events."""

    event_id: str
    crane_id: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class IngestBatchResult:
    """Batch ingestion output containing resolved slices, conflicts, and rejections."""

    batch_id: str
    accepted_count: int
    rejected_count: int
    resolved_slices: tuple[ResolvedScheduleSlice, ...]
    conflicts: tuple[IngestConflict, ...]
    rejected: tuple[RejectedEvent, ...]
    total_available_seconds_by_crane: dict[str, int] = field(default_factory=dict)
