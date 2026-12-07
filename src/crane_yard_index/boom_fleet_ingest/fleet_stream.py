"""Order-invariant crane schedule stream normalization, half-open intervals, and priority arbitration."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Iterable

from .contracts import (
    CraneEvent,
    IngestBatchResult,
    IngestConflict,
    RejectedEvent,
    ResolvedScheduleSlice,
    ScheduleWindow,
)

VALID_CRANE_TYPES = {"all_terrain", "crawler", "tower", "truck"}
VALID_STATUSES = {"AVAILABLE", "DISPATCH_LOCKED", "MAINTENANCE", "GROUNDED"}


def parse_crane_event(raw: dict[str, Any]) -> tuple[CraneEvent | None, RejectedEvent | None]:
    """Validate and normalize a raw crane schedule event payload."""
    event_id = str(raw.get("event_id", "")).strip() or "UNKNOWN_EVENT"
    crane_id = str(raw.get("crane_id", "")).strip() or "UNKNOWN_CRANE"

    if crane_id == "UNKNOWN_CRANE":
        return None, RejectedEvent(event_id, crane_id, "MISSING_CRANE_ID", "crane_id is required")

    win_raw = raw.get("window") or {}
    try:
        start_ts = int(win_raw["start_ts"])
        end_ts = int(win_raw["end_ts"])
    except (KeyError, TypeError, ValueError):
        return None, RejectedEvent(event_id, crane_id, "MALFORMED_WINDOW", "window start_ts/end_ts must be integers")

    # half-open interval [start_ts, end_ts) requires strict end_ts > start_ts
    if end_ts <= start_ts:
        return None, RejectedEvent(
            event_id,
            crane_id,
            "INVALID_HALF_OPEN_INTERVAL",
            f"half-open interval requires end_ts > start_ts, got [{start_ts}, {end_ts})",
        )

    crane_type = str(raw.get("crane_type", "")).strip()
    if crane_type not in VALID_CRANE_TYPES:
        return None, RejectedEvent(event_id, crane_id, "UNSUPPORTED_CRANE_TYPE", f"unsupported type: {crane_type}")

    status = str(raw.get("status", "AVAILABLE")).strip()
    if status not in VALID_STATUSES:
        return None, RejectedEvent(event_id, crane_id, "INVALID_STATUS", f"unsupported status: {status}")

    try:
        rated_tonnage_t = float(raw["rated_tonnage_t"])
        main_boom_m = float(raw["main_boom_m"])
        luffing_jib_m = float(raw.get("luffing_jib_m", 0.0))
        yard_lat = float(raw["yard_lat"])
        yard_lon = float(raw["yard_lon"])
        priority = int(raw["priority"])
        event_ts = int(raw["event_ts"])
        seq_id = int(raw["seq_id"])
        lmi_cert_expiry_ts = int(raw["lmi_cert_expiry_ts"])
        max_wind_grade = int(raw["max_wind_grade"])
        exposure_pos = max(1, int(raw.get("exposure_pos", 1)))
    except (KeyError, TypeError, ValueError) as exc:
        return None, RejectedEvent(event_id, crane_id, "INVALID_NUMERIC_FIELD", str(exc))

    if rated_tonnage_t <= 0 or main_boom_m <= 0 or luffing_jib_m < 0:
        return None, RejectedEvent(
            event_id,
            crane_id,
            "INVALID_PHYSICAL_SPEC",
            "tonnage and main boom must be positive; jib must be non-negative",
        )

    chart_raw = raw.get("load_chart") or []
    parsed_chart: list[tuple[float, float]] = []
    for pair in chart_raw:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            return None, RejectedEvent(event_id, crane_id, "MALFORMED_LOAD_CHART", "load_chart item must be [radius, tons]")
        radius_m, cap_t = float(pair[0]), float(pair[1])
        if radius_m <= 0 or cap_t <= 0:
            return None, RejectedEvent(event_id, crane_id, "INVALID_LOAD_CHART_POINT", "radius and tons must be > 0")
        parsed_chart.append((radius_m, cap_t))
    if not parsed_chart:
        parsed_chart.append((10.0, rated_tonnage_t))
    parsed_chart.sort(key=lambda item: item[0])

    city_code = str(raw.get("city_code", "")).strip().upper()
    if not city_code:
        return None, RejectedEvent(event_id, crane_id, "MISSING_CITY_CODE", "city_code is required")

    event = CraneEvent(
        event_id=event_id,
        seq_id=seq_id,
        crane_id=crane_id,
        crane_type=crane_type,  # type: ignore[arg-type]
        city_code=city_code,
        yard_lat=yard_lat,
        yard_lon=yard_lon,
        rated_tonnage_t=rated_tonnage_t,
        main_boom_m=main_boom_m,
        luffing_jib_m=luffing_jib_m,
        load_chart=tuple(parsed_chart),
        attachments=str(raw.get("attachments", "")).strip(),
        window=ScheduleWindow(start_ts=start_ts, end_ts=end_ts),
        status=status,  # type: ignore[arg-type]
        priority=priority,
        event_ts=event_ts,
        lmi_cert_expiry_ts=lmi_cert_expiry_ts,
        max_wind_grade=max_wind_grade,
        exposure_pos=exposure_pos,
    )
    return event, None


def _precedence_key(event: CraneEvent) -> tuple[int, int, int, str]:
    """Deterministic ranking key: smaller priority wins; tie-break newer event_ts/seq_id/event_id."""
    return (event.priority, -event.event_ts, -event.seq_id, event.event_id)


def resolve_crane_timeline(
    events: Iterable[CraneEvent],
) -> tuple[list[ResolvedScheduleSlice], list[IngestConflict]]:
    """Split overlapping half-open schedule intervals using order-invariant priority arbitration."""
    ordered = sorted(events, key=_precedence_key)
    if not ordered:
        return [], []

    boundaries = sorted({pt for ev in ordered for pt in (ev.window.start_ts, ev.window.end_ts)})
    elementary_winners: list[tuple[int, int, CraneEvent]] = []
    recorded_pairs: dict[tuple[str, str], tuple[int, int, CraneEvent, CraneEvent]] = {}

    for idx in range(len(boundaries) - 1):
        seg_start = boundaries[idx]
        seg_end = boundaries[idx + 1]
        if seg_end <= seg_start:
            continue
        seg_win = ScheduleWindow(seg_start, seg_end)
        # evaluate all covering events in deterministic precedence order, not arrival order
        covering = [ev for ev in ordered if ev.window.overlaps(seg_win)]
        if not covering:
            continue
        winner = covering[0]
        elementary_winners.append((seg_start, seg_end, winner))
        for loser in covering[1:]:
            pair_key = (winner.event_id, loser.event_id)
            if pair_key not in recorded_pairs:
                recorded_pairs[pair_key] = (seg_start, seg_end, winner, loser)
            else:
                prev_s, prev_e, w_ev, l_ev = recorded_pairs[pair_key]
                recorded_pairs[pair_key] = (min(prev_s, seg_start), max(prev_e, seg_end), w_ev, l_ev)

    # Coalesce adjacent half-open segments sharing the same winning event and status
    merged: list[ResolvedScheduleSlice] = []
    for seg_start, seg_end, winner in elementary_winners:
        if (
            merged
            and merged[-1].window.end_ts == seg_start
            and merged[-1].winning_event_id == winner.event_id
            and merged[-1].status == winner.status
        ):
            prev = merged[-1]
            merged[-1] = ResolvedScheduleSlice(
                crane_id=prev.crane_id,
                window=ScheduleWindow(prev.window.start_ts, seg_end),
                status=prev.status,
                winning_event_id=prev.winning_event_id,
                winning_priority=prev.winning_priority,
                crane_snapshot=prev.crane_snapshot,
            )
        else:
            merged.append(
                ResolvedScheduleSlice(
                    crane_id=winner.crane_id,
                    window=ScheduleWindow(seg_start, seg_end),
                    status=winner.status,
                    winning_event_id=winner.event_id,
                    winning_priority=winner.priority,
                    crane_snapshot=winner,
                )
            )

    conflicts = [
        IngestConflict(
            crane_id=winner.crane_id,
            winner_event_id=winner.event_id,
            loser_event_id=loser.event_id,
            overlap_window=ScheduleWindow(ov_s, ov_e),
            winner_priority=winner.priority,
            loser_priority=loser.priority,
            reason_code="PRIORITY_PREEMPTION",
        )
        for ov_s, ov_e, winner, loser in sorted(
            recorded_pairs.values(),
            key=lambda item: (item[0], item[2].event_id, item[3].event_id),
        )
    ]
    return merged, conflicts


def process_fleet_batch(batch_id: str, raw_events: Iterable[dict[str, Any]]) -> IngestBatchResult:
    """Ingest a batch of raw crane events and produce conflict-free half-open slices."""
    valid_by_crane: dict[str, list[CraneEvent]] = defaultdict(list)
    rejected: list[RejectedEvent] = []
    accepted_count = 0

    for raw in raw_events:
        parsed, err = parse_crane_event(raw)
        if err is not None:
            rejected.append(err)
            continue
        assert parsed is not None
        valid_by_crane[parsed.crane_id].append(parsed)
        accepted_count += 1

    all_slices: list[ResolvedScheduleSlice] = []
    all_conflicts: list[IngestConflict] = []
    available_seconds: dict[str, int] = {}

    for crane_id in sorted(valid_by_crane):
        slices, conflicts = resolve_crane_timeline(valid_by_crane[crane_id])
        all_slices.extend(slices)
        all_conflicts.extend(conflicts)
        # sum durations of disjoint half-open [start, end) slices without endpoint overlap
        available_seconds[crane_id] = sum(
            s.window.duration_seconds() for s in slices if s.status == "AVAILABLE"
        )

    return IngestBatchResult(
        batch_id=batch_id,
        accepted_count=accepted_count,
        rejected_count=len(rejected),
        resolved_slices=tuple(all_slices),
        conflicts=tuple(all_conflicts),
        rejected=tuple(rejected),
        total_available_seconds_by_crane=available_seconds,
    )
