"""Safety tombstone compiler with half-open grounding intervals and overlap conflict detection."""

from __future__ import annotations

from collections import defaultdict
import hashlib
import json
from typing import Any, Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow

from .contracts import (
    SafetyGroundingRule,
    SafetyWindowConflict,
    TombstoneRecord,
    TombstoneSnapshot,
)


def parse_safety_rule(raw: dict[str, Any]) -> tuple[SafetyGroundingRule | None, tuple[str, str] | None]:
    """Validate and construct a half-open safety grounding rule."""
    rule_id = str(raw.get("rule_id", "")).strip() or "UNKNOWN_RULE"
    crane_id = str(raw.get("crane_id", "")).strip()
    if not crane_id:
        return None, (rule_id, "MISSING_CRANE_ID")
    try:
        start_ts = int(raw["ground_start_ts"])
        end_ts = int(raw["ground_end_ts"])
        wind_limit = int(raw.get("wind_grade_threshold", 6))
        severity = int(raw.get("severity", 50))
    except (KeyError, TypeError, ValueError):
        return None, (rule_id, "INVALID_SAFETY_FIELDS")

    # safety effective window must be strict half-open [start, end)
    if end_ts <= start_ts:
        return None, (rule_id, "INVALID_HALF_OPEN_SAFETY_WINDOW")

    reason_code = str(raw.get("reason_code", "SAFETY_GROUNDED")).strip() or "SAFETY_GROUNDED"
    source = str(raw.get("source", "lmi_inspection")).strip() or "lmi_inspection"
    return (
        SafetyGroundingRule(
            rule_id=rule_id,
            crane_id=crane_id,
            reason_code=reason_code,
            ground_window=ScheduleWindow(start_ts=start_ts, end_ts=end_ts),
            wind_grade_threshold=wind_limit,
            severity=severity,
            source=source,
        ),
        None,
    )


def compile_crane_tombstones(
    rules: Iterable[SafetyGroundingRule],
) -> tuple[list[TombstoneRecord], list[SafetyWindowConflict]]:
    """Compile overlapping safety rules into elementary half-open tombstones + conflict markers."""
    ordered = sorted(
        rules,
        key=lambda r: (-r.severity, r.ground_window.start_ts, r.ground_window.end_ts, r.rule_id),
    )
    if not ordered:
        return [], []

    boundaries = sorted(
        {pt for rule in ordered for pt in (rule.ground_window.start_ts, rule.ground_window.end_ts)}
    )
    records: list[TombstoneRecord] = []
    pair_overlaps: dict[tuple[str, str], tuple[int, int, SafetyGroundingRule, SafetyGroundingRule]] = {}

    for idx in range(len(boundaries) - 1):
        seg_start = boundaries[idx]
        seg_end = boundaries[idx + 1]
        if seg_end <= seg_start:
            continue
        seg_win = ScheduleWindow(seg_start, seg_end)
        active = [rule for rule in ordered if rule.ground_window.overlaps(seg_win)]
        if not active:
            continue
        primary = active[0]
        # explicitly flag overlapping safety effective windows rather than silently overwriting
        for secondary in active[1:]:
            key = (primary.rule_id, secondary.rule_id)
            if key not in pair_overlaps:
                pair_overlaps[key] = (seg_start, seg_end, primary, secondary)
            else:
                prev_s, prev_e, p_r, s_r = pair_overlaps[key]
                pair_overlaps[key] = (min(prev_s, seg_start), max(prev_e, seg_end), p_r, s_r)

        reason_codes = tuple(sorted({r.reason_code for r in active}))
        min_wind = min(r.wind_grade_threshold for r in active)
        records.append(
            TombstoneRecord(
                crane_id=primary.crane_id,
                window=seg_win,
                effective_rule_id=primary.rule_id,
                reason_codes=reason_codes,
                max_severity=primary.severity,
                wind_grade_threshold=min_wind,
            )
        )

    # Coalesce adjacent records with identical effective rule, reasons, and wind threshold
    coalesced: list[TombstoneRecord] = []
    for rec in records:
        if (
            coalesced
            and coalesced[-1].window.end_ts == rec.window.start_ts
            and coalesced[-1].effective_rule_id == rec.effective_rule_id
            and coalesced[-1].reason_codes == rec.reason_codes
            and coalesced[-1].wind_grade_threshold == rec.wind_grade_threshold
        ):
            prev = coalesced[-1]
            coalesced[-1] = TombstoneRecord(
                crane_id=prev.crane_id,
                window=ScheduleWindow(prev.window.start_ts, rec.window.end_ts),
                effective_rule_id=prev.effective_rule_id,
                reason_codes=prev.reason_codes,
                max_severity=prev.max_severity,
                wind_grade_threshold=prev.wind_grade_threshold,
            )
        else:
            coalesced.append(rec)

    conflicts = [
        SafetyWindowConflict(
            crane_id=p_rule.crane_id,
            primary_rule_id=p_rule.rule_id,
            overlapping_rule_id=s_rule.rule_id,
            overlap_window=ScheduleWindow(ov_s, ov_e),
        )
        for ov_s, ov_e, p_rule, s_rule in sorted(
            pair_overlaps.values(),
            key=lambda item: (item[0], item[2].rule_id, item[3].rule_id),
        )
    ]
    return coalesced, conflicts


def build_tombstone_snapshot(
    raw_rules: Iterable[dict[str, Any]],
    epoch_id: int,
    config_hash: str,
) -> TombstoneSnapshot:
    """Build an immutable safety tombstone snapshot bound to (epoch_id, config_hash)."""
    by_crane: dict[str, list[SafetyGroundingRule]] = defaultdict(list)
    rejected: list[tuple[str, str]] = []
    for raw in raw_rules:
        parsed, err = parse_safety_rule(raw)
        if err is not None:
            rejected.append(err)
            continue
        assert parsed is not None
        by_crane[parsed.crane_id].append(parsed)

    records_by_crane: dict[str, tuple[TombstoneRecord, ...]] = {}
    all_conflicts: list[SafetyWindowConflict] = []
    for crane_id in sorted(by_crane):
        recs, conflicts = compile_crane_tombstones(by_crane[crane_id])
        if recs:
            records_by_crane[crane_id] = tuple(recs)
        all_conflicts.extend(conflicts)

    digest_payload = json.dumps(
        {
            "epoch_id": epoch_id,
            "config_hash": config_hash,
            "cranes": sorted(records_by_crane.keys()),
            "rule_count": sum(len(v) for v in by_crane.values()),
        },
        sort_keys=True,
    )
    snap_hash = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()[:12]
    return TombstoneSnapshot(
        snapshot_id=f"tomb_e{epoch_id}_{snap_hash}",
        epoch_id=epoch_id,
        config_hash=config_hash,
        records_by_crane=records_by_crane,
        conflicts=tuple(all_conflicts),
        rejected_rules=tuple(rejected),
    )
