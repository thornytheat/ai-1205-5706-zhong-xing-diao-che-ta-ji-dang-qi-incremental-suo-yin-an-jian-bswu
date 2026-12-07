"""Order-independent weather bulletin resolution and lift-window wind adjudication.

Resolution is computed from the full bulletin set on every version change, so the
arrival order of bulletins never affects the outcome:

- A CORRECTION voids the bulletin it references over the intersection of their
  half-open windows and contributes its own wind-grade coverage.
- A RETRACTION voids the referenced bulletin over the intersection, leaving a
  coverage gap (缺报时段) that fails closed.
- An EMERGENCY_CANCEL (销号) voids the referenced EMERGENCY_STOP; routine forecast
  refreshes never touch the emergency lane, so un-cancelled stops stay effective.
- Among live wind bulletins covering the same segment, the highest ``issued_seq``
  wins, so a late-arriving old forecast record can never overwrite an effective
  correction.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow

from .contracts import (
    BULLETIN_KINDS,
    REASON_COVERAGE_GAP,
    REASON_EMERGENCY_STOP,
    REASON_WIND_EXCEEDED,
    SEGMENT_COVERAGE_GAP,
    SEGMENT_EMERGENCY_STOP,
    SEGMENT_SUPPORTED,
    WIND_LANE_KINDS,
    WIND_VOID_KINDS,
    BulletinRejection,
    CityForecastSnapshot,
    EmergencyStopSegment,
    LiftWindAdjudication,
    ResolvedWindSegment,
    WeatherBulletin,
    WindSupportSegment,
)

MAX_WIND_GRADE_SCALE = 17  # Beaufort scale upper bound


def parse_bulletin(raw: dict[str, Any]) -> tuple[WeatherBulletin | None, BulletinRejection | None]:
    """Validate and construct a normalized weather bulletin from a raw JSON dict."""
    bulletin_id = str(raw.get("bulletin_id", "")).strip() or "UNKNOWN_BULLETIN"

    kind = str(raw.get("kind", "")).strip().upper()
    if kind not in BULLETIN_KINDS:
        return None, BulletinRejection(bulletin_id, "INVALID_BULLETIN_KIND", f"unsupported kind {kind!r}")

    city_code = str(raw.get("city_code", "")).strip().upper()
    if not city_code:
        return None, BulletinRejection(bulletin_id, "MISSING_CITY_CODE", "city_code is required")

    win_raw = raw.get("target_window") or {}
    try:
        start_ts = int(win_raw["start_ts"])
        end_ts = int(win_raw["end_ts"])
    except (KeyError, TypeError, ValueError):
        return None, BulletinRejection(bulletin_id, "INVALID_HALF_OPEN_BULLETIN_WINDOW", "target_window needs int start_ts/end_ts")
    if end_ts <= start_ts:
        return None, BulletinRejection(
            bulletin_id,
            "INVALID_HALF_OPEN_BULLETIN_WINDOW",
            f"target_window must be half-open [start, end), got [{start_ts}, {end_ts})",
        )

    try:
        issued_seq = int(raw["issued_seq"])
    except (KeyError, TypeError, ValueError):
        return None, BulletinRejection(bulletin_id, "INVALID_ISSUED_SEQ", "issued_seq must be an integer")

    wind_grade: int | None = None
    if kind in WIND_LANE_KINDS:
        try:
            wind_grade = int(raw["wind_grade"])
        except (KeyError, TypeError, ValueError):
            return None, BulletinRejection(bulletin_id, "INVALID_WIND_GRADE", "wind_grade must be an integer")
        if not 0 <= wind_grade <= MAX_WIND_GRADE_SCALE:
            return None, BulletinRejection(
                bulletin_id, "INVALID_WIND_GRADE", f"wind_grade {wind_grade} outside 0..{MAX_WIND_GRADE_SCALE}"
            )

    references = str(raw.get("references", "")).strip() or None
    if kind in WIND_VOID_KINDS or kind == "EMERGENCY_CANCEL":
        if references is None:
            return None, BulletinRejection(bulletin_id, "MISSING_REFERENCE", f"{kind} must reference a bulletin_id")

    reason_code = str(raw.get("reason_code", "")).strip()
    if not reason_code:
        reason_code = REASON_EMERGENCY_STOP if kind == "EMERGENCY_STOP" else kind

    try:
        issued_ts = int(raw.get("issued_ts", 0))
    except (TypeError, ValueError):
        issued_ts = 0

    return (
        WeatherBulletin(
            bulletin_id=bulletin_id,
            kind=kind,  # type: ignore[arg-type]
            station_id=str(raw.get("station_id", "")).strip() or "UNKNOWN_STATION",
            city_code=city_code,
            target_window=ScheduleWindow(start_ts=start_ts, end_ts=end_ts),
            issued_seq=issued_seq,
            wind_grade=wind_grade,
            references=references,
            reason_code=reason_code,
            issued_ts=issued_ts,
        ),
        None,
    )


def _subtract_window(base: ScheduleWindow, cuts: Iterable[ScheduleWindow]) -> list[ScheduleWindow]:
    """Subtract half-open cut intervals from base, returning remaining half-open pieces."""
    pieces = [base]
    for cut in cuts:
        nxt: list[ScheduleWindow] = []
        for piece in pieces:
            if not piece.overlaps(cut):
                nxt.append(piece)
                continue
            if piece.start_ts < cut.start_ts:
                nxt.append(ScheduleWindow(piece.start_ts, min(cut.start_ts, piece.end_ts)))
            if cut.end_ts < piece.end_ts:
                nxt.append(ScheduleWindow(max(cut.end_ts, piece.start_ts), piece.end_ts))
        pieces = nxt
    return [p for p in pieces if p.end_ts > p.start_ts]


def _elementary_boundaries(windows: Iterable[ScheduleWindow]) -> list[int]:
    return sorted({pt for w in windows for pt in (w.start_ts, w.end_ts)})


def resolve_city_snapshot(
    city_code: str,
    bulletins: Iterable[WeatherBulletin],
    bulletin_version: int,
) -> CityForecastSnapshot:
    """Resolve all bulletins of one city into deterministic wind and emergency segments."""
    city = city_code.strip().upper()
    items = sorted(bulletins, key=lambda b: (b.issued_seq, b.bulletin_id))
    by_id = {b.bulletin_id: b for b in items}

    # Explicit voiding: corrections/retractions cut the referenced wind-lane bulletin,
    # emergency cancels cut the referenced emergency stop. Cross-lane references are
    # ignored so a routine refresh can never cancel an emergency stop.
    void_cuts: dict[str, list[ScheduleWindow]] = defaultdict(list)
    dangling: list[str] = []
    for b in items:
        if b.kind in WIND_VOID_KINDS or b.kind == "EMERGENCY_CANCEL":
            target = by_id.get(b.references or "")
            if target is None:
                dangling.append(b.bulletin_id)
                continue
            if b.kind == "EMERGENCY_CANCEL":
                if target.kind == "EMERGENCY_STOP":
                    void_cuts[target.bulletin_id].append(b.target_window)
            elif target.kind in WIND_LANE_KINDS:
                void_cuts[target.bulletin_id].append(b.target_window)

    # Routine forecast lane: live coverage of each FORECAST/CORRECTION after voiding.
    wind_live: list[tuple[ScheduleWindow, WeatherBulletin]] = []
    for b in items:
        if b.kind in WIND_LANE_KINDS:
            for piece in _subtract_window(b.target_window, void_cuts.get(b.bulletin_id, [])):
                wind_live.append((piece, b))

    wind_segments: list[ResolvedWindSegment] = []
    bounds = _elementary_boundaries(w for w, _ in wind_live)
    for seg_start, seg_end in zip(bounds, bounds[1:]):
        covering = [b for w, b in wind_live if w.start_ts <= seg_start and w.end_ts >= seg_end]
        if not covering:
            continue
        top = max(covering, key=lambda b: (b.issued_seq, b.bulletin_id))
        assert top.wind_grade is not None
        seg_win = ScheduleWindow(seg_start, seg_end)
        if (
            wind_segments
            and wind_segments[-1].window.end_ts == seg_start
            and wind_segments[-1].source_bulletin_id == top.bulletin_id
            and wind_segments[-1].wind_grade == top.wind_grade
        ):
            prev = wind_segments[-1]
            wind_segments[-1] = ResolvedWindSegment(
                window=ScheduleWindow(prev.window.start_ts, seg_end),
                wind_grade=prev.wind_grade,
                source_bulletin_id=prev.source_bulletin_id,
                issued_seq=prev.issued_seq,
            )
        else:
            wind_segments.append(
                ResolvedWindSegment(window=seg_win, wind_grade=top.wind_grade, source_bulletin_id=top.bulletin_id, issued_seq=top.issued_seq)
            )

    # Emergency lane: stops stay active until explicitly cancelled (销号).
    em_live: list[tuple[ScheduleWindow, WeatherBulletin]] = []
    for b in items:
        if b.kind == "EMERGENCY_STOP":
            for piece in _subtract_window(b.target_window, void_cuts.get(b.bulletin_id, [])):
                em_live.append((piece, b))

    emergency_segments: list[EmergencyStopSegment] = []
    em_bounds = _elementary_boundaries(w for w, _ in em_live)
    for seg_start, seg_end in zip(em_bounds, em_bounds[1:]):
        covering = [b for w, b in em_live if w.start_ts <= seg_start and w.end_ts >= seg_end]
        if not covering:
            continue
        reasons = tuple(sorted({b.reason_code for b in covering}))
        sources = tuple(sorted({b.bulletin_id for b in covering}))
        if (
            emergency_segments
            and emergency_segments[-1].window.end_ts == seg_start
            and emergency_segments[-1].reason_codes == reasons
            and emergency_segments[-1].source_bulletin_ids == sources
        ):
            prev = emergency_segments[-1]
            emergency_segments[-1] = EmergencyStopSegment(
                window=ScheduleWindow(prev.window.start_ts, seg_end),
                reason_codes=prev.reason_codes,
                source_bulletin_ids=prev.source_bulletin_ids,
            )
        else:
            emergency_segments.append(
                EmergencyStopSegment(window=ScheduleWindow(seg_start, seg_end), reason_codes=reasons, source_bulletin_ids=sources)
            )

    return CityForecastSnapshot(
        city_code=city,
        bulletin_version=bulletin_version,
        bulletin_count=len(items),
        wind_segments=tuple(wind_segments),
        emergency_segments=tuple(emergency_segments),
        dangling_references=tuple(sorted(dangling)),
    )


def adjudicate_lift_window(
    snapshot: CityForecastSnapshot,
    req_window: ScheduleWindow,
    crane_wind_limit: int | None,
    default_wind_limit: int,
) -> LiftWindAdjudication:
    """Rule which sub-windows of a lift the current forecasts still support.

    The lift window is split at forecast/emergency boundaries. Emergency stops
    outrank wind coverage; uncovered sub-windows are coverage gaps that fail
    closed. The gate is enforced for a city once its ledger holds any bulletin.
    """
    if snapshot.bulletin_count == 0:
        return LiftWindAdjudication(
            city_code=snapshot.city_code,
            req_window=req_window,
            enforced=False,
            blocked=False,
            reason_codes=(),
            max_wind_grade=None,
            segments=(),
            bulletin_version=snapshot.bulletin_version,
        )

    limit = default_wind_limit if crane_wind_limit is None else crane_wind_limit
    bounds = {req_window.start_ts, req_window.end_ts}
    for seg in snapshot.wind_segments:
        if seg.window.overlaps(req_window):
            bounds.add(max(seg.window.start_ts, req_window.start_ts))
            bounds.add(min(seg.window.end_ts, req_window.end_ts))
    for seg in snapshot.emergency_segments:
        if seg.window.overlaps(req_window):
            bounds.add(max(seg.window.start_ts, req_window.start_ts))
            bounds.add(min(seg.window.end_ts, req_window.end_ts))
    ordered = sorted(bounds)

    segments: list[WindSupportSegment] = []
    reasons: set[str] = set()
    max_grade: int | None = None
    for seg_start, seg_end in zip(ordered, ordered[1:]):
        piece = ScheduleWindow(seg_start, seg_end)
        stop = next((s for s in snapshot.emergency_segments if s.window.start_ts <= seg_start and s.window.end_ts >= seg_end), None)
        wind = next((s for s in snapshot.wind_segments if s.window.start_ts <= seg_start and s.window.end_ts >= seg_end), None)
        if stop is not None:
            state, grade, source, reason = SEGMENT_EMERGENCY_STOP, None, stop.source_bulletin_ids[0], stop.reason_codes[0]
            reasons.update(stop.reason_codes)
        elif wind is None:
            state, grade, source, reason = SEGMENT_COVERAGE_GAP, None, None, REASON_COVERAGE_GAP
            reasons.add(REASON_COVERAGE_GAP)
        else:
            state, grade, source = SEGMENT_SUPPORTED, wind.wind_grade, wind.source_bulletin_id
            max_grade = wind.wind_grade if max_grade is None else max(max_grade, wind.wind_grade)
            if wind.wind_grade > limit:
                reason = REASON_WIND_EXCEEDED
                reasons.add(REASON_WIND_EXCEEDED)
            else:
                reason = None
        candidate = WindSupportSegment(window=piece, state=state, wind_grade=grade, source_bulletin_id=source, reason_code=reason)
        if (
            segments
            and segments[-1].window.end_ts == seg_start
            and segments[-1].state == candidate.state
            and segments[-1].wind_grade == candidate.wind_grade
            and segments[-1].source_bulletin_id == candidate.source_bulletin_id
            and segments[-1].reason_code == candidate.reason_code
        ):
            prev = segments[-1]
            segments[-1] = WindSupportSegment(
                window=ScheduleWindow(prev.window.start_ts, seg_end),
                state=prev.state,
                wind_grade=prev.wind_grade,
                source_bulletin_id=prev.source_bulletin_id,
                reason_code=prev.reason_code,
            )
        else:
            segments.append(candidate)

    return LiftWindAdjudication(
        city_code=snapshot.city_code,
        req_window=req_window,
        enforced=True,
        blocked=bool(reasons),
        reason_codes=tuple(sorted(reasons)),
        max_wind_grade=max_grade,
        segments=tuple(segments),
        bulletin_version=snapshot.bulletin_version,
    )
