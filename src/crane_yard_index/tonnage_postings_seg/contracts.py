"""Data contracts for incremental tonnage, boom, jib, and city inverted posting segments."""

from __future__ import annotations

from dataclasses import dataclass, field

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow


@dataclass(frozen=True)
class SegmentBuildConfig:
    """Hyperparameters governing bucketing and BM25 indexing; changes alter config_hash."""

    tonnage_buckets_t: tuple[int, ...] = (50, 100, 200, 350, 500, 800, 1200)
    boom_tiers_m: tuple[int, ...] = (36, 52, 72, 96, 120)
    jib_tiers_m: tuple[int, ...] = (0, 18, 36, 54, 72)
    bm25_k1: float = 1.4
    bm25_b: float = 0.75


@dataclass(frozen=True)
class PostingEntry:
    """Single crane availability posting inside an inverted segment."""

    posting_id: str
    crane_id: str
    crane_type: str
    city_code: str
    yard_lat: float
    yard_lon: float
    tonnage_bucket_t: int
    boom_tier_m: int
    jib_tier_m: int
    rated_tonnage_t: float
    main_boom_m: float
    luffing_jib_m: float
    load_chart: tuple[tuple[float, float], ...]
    available_windows: tuple[ScheduleWindow, ...]
    lmi_cert_expiry_ts: int
    max_wind_grade: int
    exposure_pos: int
    attachment_tokens: tuple[str, ...]
    term_freqs: dict[str, int]


@dataclass(frozen=True)
class PostingSegment:
    """Immutable inverted segment bound to a specific (epoch_id, config_hash)."""

    segment_id: str
    epoch_id: int
    config_hash: str
    input_digest: str
    entries_by_crane: dict[str, PostingEntry]
    bucket_postings: dict[tuple[str, int, int, int], tuple[str, ...]]
    inverted_terms: dict[str, tuple[str, ...]]
    avg_doc_len: float
    doc_freq: dict[str, int]


@dataclass(frozen=True)
class SegmentStats:
    """Telemetry summary for posting segment builds and cache invalidations."""

    epoch_id: int
    config_hash: str
    total_cranes: int
    total_buckets: int
    total_terms: int
    cache_hits: int
    cache_rebuilds: int
    invalidation_reasons: tuple[str, ...] = field(default_factory=tuple)
