"""Incremental inverted posting builder, load-chart curve evaluator, and BM25 tokenizer."""

from __future__ import annotations

from collections import Counter, defaultdict
import re
from typing import Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ResolvedScheduleSlice, ScheduleWindow
from crane_yard_index.core.yard_wal import compute_payload_hash

from .contracts import PostingEntry, PostingSegment, SegmentBuildConfig

_ASCII_WORD_RE = re.compile(r"[a-z0-9]+")
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")


def tokenize_attachment_text(text: str) -> tuple[str, ...]:
    """Tokenize mixed Chinese/English crane attachment descriptions into deterministic terms."""
    lowered = text.lower().strip()
    if not lowered:
        return ()
    tokens: list[str] = []
    tokens.extend(_ASCII_WORD_RE.findall(lowered))
    for run in _CJK_RUN_RE.findall(lowered):
        if len(run) == 1:
            tokens.append(run)
        else:
            for idx in range(len(run) - 1):
                tokens.append(run[idx : idx + 2])
            if len(run) >= 3:
                tokens.append(run)
    return tuple(tokens)


def assign_bucket(value: float, thresholds: tuple[int, ...]) -> int:
    """Map continuous tonnage or boom/jib length to the highest floor bucket <= value."""
    sorted_bounds = sorted(thresholds)
    chosen = sorted_bounds[0]
    for bound in sorted_bounds:
        if value >= bound:
            chosen = bound
        else:
            break
    return chosen


def interpolate_rated_capacity(load_chart: tuple[tuple[float, float], ...], radius_m: float) -> float:
    """Evaluate rated lifting capacity (tons) at lift radius via piecewise linear interpolation."""
    if not load_chart or radius_m <= 0.0:
        return 0.0
    ordered = sorted(load_chart, key=lambda item: item[0])
    if radius_m < ordered[0][0]:
        return ordered[0][1]
    if radius_m > ordered[-1][0]:
        return 0.0
    for idx in range(len(ordered) - 1):
        r0, t0 = ordered[idx]
        r1, t1 = ordered[idx + 1]
        if r0 <= radius_m <= r1:
            if r1 == r0:
                return min(t0, t1)
            ratio = (radius_m - r0) / (r1 - r0)
            return t0 + ratio * (t1 - t0)
    return ordered[-1][1]


def merge_adjacent_windows(windows: Iterable[ScheduleWindow]) -> tuple[ScheduleWindow, ...]:
    """Coalesce contiguous or touching half-open windows [a, b) + [b, c) into [a, c)."""
    ordered = sorted(windows, key=lambda w: (w.start_ts, w.end_ts))
    merged: list[ScheduleWindow] = []
    for win in ordered:
        if win.end_ts <= win.start_ts:
            continue
        if merged and merged[-1].end_ts >= win.start_ts:
            merged[-1] = ScheduleWindow(merged[-1].start_ts, max(merged[-1].end_ts, win.end_ts))
        else:
            merged.append(win)
    return tuple(merged)


def compute_segment_config_hash(config: SegmentBuildConfig) -> str:
    """Compute canonical configuration digest for cache invalidation."""
    return compute_payload_hash(
        {
            "tonnage_buckets_t": list(config.tonnage_buckets_t),
            "boom_tiers_m": list(config.boom_tiers_m),
            "jib_tiers_m": list(config.jib_tiers_m),
            "bm25_k1": round(config.bm25_k1, 6),
            "bm25_b": round(config.bm25_b, 6),
        }
    )[:16]


def compute_slices_digest(slices: Iterable[ResolvedScheduleSlice]) -> str:
    """Compute canonical digest of available crane slices for incremental rebuild checks."""
    payload = [
        [
            sl.crane_id,
            sl.window.start_ts,
            sl.window.end_ts,
            sl.status,
            sl.winning_event_id,
        ]
        for sl in sorted(slices, key=lambda s: (s.crane_id, s.window.start_ts, s.window.end_ts))
        if sl.status == "AVAILABLE"
    ]
    return compute_payload_hash(payload)[:16]


def build_posting_segment(
    slices: Iterable[ResolvedScheduleSlice],
    epoch_id: int,
    config: SegmentBuildConfig,
    config_hash: str | None = None,
) -> PostingSegment:
    """Build an immutable inverted posting segment from resolved AVAILABLE crane slices."""
    effective_cfg_hash = config_hash or compute_segment_config_hash(config)
    grouped: dict[str, list[ResolvedScheduleSlice]] = defaultdict(list)
    for sl in slices:
        if sl.status == "AVAILABLE":
            grouped[sl.crane_id].append(sl)

    entries_by_crane: dict[str, PostingEntry] = {}
    bucket_map: dict[tuple[str, int, int, int], list[str]] = defaultdict(list)
    inverted_map: dict[str, list[str]] = defaultdict(list)
    doc_freq: Counter[str] = Counter()
    total_tokens = 0

    for crane_id in sorted(grouped):
        crane_slices = grouped[crane_id]
        snap = max(crane_slices, key=lambda s: (s.crane_snapshot.event_ts, s.crane_snapshot.seq_id)).crane_snapshot
        merged_windows = merge_adjacent_windows(sl.window for sl in crane_slices)
        if not merged_windows:
            continue

        ton_bucket = assign_bucket(snap.rated_tonnage_t, config.tonnage_buckets_t)
        boom_tier = assign_bucket(snap.main_boom_m, config.boom_tiers_m)
        jib_tier = assign_bucket(snap.luffing_jib_m, config.jib_tiers_m)
        tokens = tokenize_attachment_text(snap.attachments)
        tf = dict(Counter(tokens))
        total_tokens += len(tokens)

        entry = PostingEntry(
            posting_id=f"seg-{epoch_id}-{crane_id}",
            crane_id=crane_id,
            crane_type=snap.crane_type,
            city_code=snap.city_code,
            yard_lat=snap.yard_lat,
            yard_lon=snap.yard_lon,
            tonnage_bucket_t=ton_bucket,
            boom_tier_m=boom_tier,
            jib_tier_m=jib_tier,
            rated_tonnage_t=snap.rated_tonnage_t,
            main_boom_m=snap.main_boom_m,
            luffing_jib_m=snap.luffing_jib_m,
            load_chart=snap.load_chart,
            available_windows=merged_windows,
            lmi_cert_expiry_ts=snap.lmi_cert_expiry_ts,
            max_wind_grade=snap.max_wind_grade,
            exposure_pos=snap.exposure_pos,
            attachment_tokens=tokens,
            term_freqs=tf,
        )
        entries_by_crane[crane_id] = entry
        bucket_map[(snap.city_code, ton_bucket, boom_tier, jib_tier)].append(crane_id)
        for term in sorted(tf):
            inverted_map[term].append(crane_id)
            doc_freq[term] += 1

    avg_doc_len = (total_tokens / len(entries_by_crane)) if entries_by_crane else 0.0
    input_digest = compute_slices_digest(sl for grp in grouped.values() for sl in grp)
    segment_id = f"seg_e{epoch_id}_{effective_cfg_hash[:8]}_{input_digest[:8]}"

    return PostingSegment(
        segment_id=segment_id,
        epoch_id=epoch_id,
        config_hash=effective_cfg_hash,
        input_digest=input_digest,
        entries_by_crane=entries_by_crane,
        bucket_postings={k: tuple(sorted(v)) for k, v in bucket_map.items()},
        inverted_terms={k: tuple(sorted(v)) for k, v in inverted_map.items()},
        avg_doc_len=avg_doc_len,
        doc_freq=dict(doc_freq),
    )
