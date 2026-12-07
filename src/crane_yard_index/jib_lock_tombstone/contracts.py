"""Data contracts for LMI calibration expiry, wind-grade, and jib lockout tombstones."""

from __future__ import annotations

from dataclasses import dataclass, field

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow


@dataclass(frozen=True)
class SafetyGroundingRule:
    """Half-open safety grounding rule [ground_start_ts, ground_end_ts) for a crane."""

    rule_id: str
    crane_id: str
    reason_code: str
    ground_window: ScheduleWindow
    wind_grade_threshold: int
    severity: int
    source: str = "lmi_inspection"


@dataclass(frozen=True)
class SafetyWindowConflict:
    """Explicit conflict marker when two safety grounding rules overlap on the same crane."""

    crane_id: str
    primary_rule_id: str
    overlapping_rule_id: str
    overlap_window: ScheduleWindow
    reason_code: str = "OVERLAPPING_SAFETY_WINDOW"


@dataclass(frozen=True)
class TombstoneRecord:
    """Compiled crane safety tombstone blocking dispatch inside [ground_start, ground_end)."""

    crane_id: str
    window: ScheduleWindow
    effective_rule_id: str
    reason_codes: tuple[str, ...]
    max_severity: int
    wind_grade_threshold: int


@dataclass(frozen=True)
class TombstoneSnapshot:
    """Immutable safety tombstone index bound to (epoch_id, config_hash)."""

    snapshot_id: str
    epoch_id: int
    config_hash: str
    records_by_crane: dict[str, tuple[TombstoneRecord, ...]]
    conflicts: tuple[SafetyWindowConflict, ...]
    rejected_rules: tuple[tuple[str, str], ...] = field(default_factory=tuple)
