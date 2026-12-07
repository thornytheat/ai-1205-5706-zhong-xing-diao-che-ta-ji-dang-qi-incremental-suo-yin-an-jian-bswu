"""Public service facade for safety tombstone evaluation and epoch-bound invalidation."""

from __future__ import annotations

from typing import Any, Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow

from .contracts import SafetyWindowConflict, TombstoneRecord, TombstoneSnapshot
from .safety_tombstone import build_tombstone_snapshot


class SafetyTombstoneService:
    """Manages crane safety grounding tombstones and cross-epoch cache coherence."""

    def __init__(self, default_wind_limit: int = 6) -> None:
        self._default_wind_limit = default_wind_limit
        self._active_epoch_id: int = 0
        self._active_config_hash: str = "init"
        self._raw_rules: list[dict[str, Any]] = []
        self._snapshot: TombstoneSnapshot | None = None

    @property
    def active_epoch_id(self) -> int:
        return self._active_epoch_id

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    def apply_epoch_propagation(self, epoch_id: int, config_hash: str) -> TombstoneSnapshot:
        """Update active generation/config hash and recompile tombstones if stale."""
        if epoch_id != self._active_epoch_id or config_hash != self._active_config_hash:
            self._active_epoch_id = epoch_id
            self._active_config_hash = config_hash
            self._snapshot = build_tombstone_snapshot(
                self._raw_rules,
                epoch_id=self._active_epoch_id,
                config_hash=self._active_config_hash,
            )
        assert self._snapshot is not None
        return self._snapshot

    def register_rules(self, raw_rules: Iterable[dict[str, Any]], replace: bool = True) -> TombstoneSnapshot:
        """Load safety grounding rules and compile conflict-aware tombstone snapshot."""
        if replace:
            self._raw_rules = list(raw_rules)
        else:
            self._raw_rules.extend(raw_rules)
        self._snapshot = build_tombstone_snapshot(
            self._raw_rules,
            epoch_id=self._active_epoch_id,
            config_hash=self._active_config_hash,
        )
        return self._snapshot

    def is_crane_blocked(
        self,
        crane_id: str,
        req_window: ScheduleWindow,
        forecast_wind_grade: int,
        lmi_cert_expiry_ts: int,
        crane_max_wind_grade: int | None = None,
    ) -> tuple[bool, tuple[str, ...]]:
        """Check whether a crane is grounded during [req_start, req_end) by LMI, wind, or tombstones."""
        reasons: list[str] = []
        if lmi_cert_expiry_ts < req_window.end_ts:
            reasons.append("LMI_CERT_EXPIRED_DURING_LIFT")

        effective_wind_cap = (
            self._default_wind_limit
            if crane_max_wind_grade is None
            else crane_max_wind_grade
        )
        if forecast_wind_grade > effective_wind_cap:
            reasons.append("WIND_GRADE_EXCEEDS_CRANE_RATING")

        if self._snapshot is not None:
            for rec in self._snapshot.records_by_crane.get(crane_id, ()):
                # half-open overlap check; [a, b) and [b, c) do not block each other
                if rec.window.overlaps(req_window):
                    reasons.extend(rec.reason_codes)

        deduped = tuple(sorted(set(reasons)))
        return bool(deduped), deduped

    def get_snapshot(self) -> TombstoneSnapshot:
        """Return active tombstone snapshot aligned with (epoch_id, config_hash)."""
        if (
            self._snapshot is None
            or self._snapshot.epoch_id != self._active_epoch_id
            or self._snapshot.config_hash != self._active_config_hash
        ):
            self._snapshot = build_tombstone_snapshot(
                self._raw_rules,
                epoch_id=self._active_epoch_id,
                config_hash=self._active_config_hash,
            )
        return self._snapshot

    def list_conflicts(self) -> tuple[SafetyWindowConflict, ...]:
        """Return detected overlapping safety window conflicts."""
        return self.get_snapshot().conflicts

    def list_tombstones(self, crane_id: str | None = None) -> list[TombstoneRecord]:
        """List active compiled tombstone records."""
        snap = self.get_snapshot()
        if crane_id is not None:
            return list(snap.records_by_crane.get(crane_id, ()))
        out: list[TombstoneRecord] = []
        for cid in sorted(snap.records_by_crane):
            out.extend(snap.records_by_crane[cid])
        return out
