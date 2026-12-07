"""Data contracts for multi-signal crane retrieval, score fusion, calibration, and ranking metrics."""

from __future__ import annotations

from dataclasses import dataclass, field

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow


@dataclass(frozen=True)
class RetrieverConfig:
    """Hyperparameters for multi-channel fusion, IPS debiasing, and softmax calibration."""

    rrf_k: int = 60
    ips_gamma: float = 0.85
    weight_capacity: float = 0.45
    weight_distance: float = 0.30
    weight_bm25: float = 0.25
    distance_half_life_km: float = 180.0
    softmax_temperature: float = 1.0


@dataclass(frozen=True)
class LiftQuery:
    """Heavy lift dispatch search query with physical, schedule, and safety constraints."""

    query_id: str
    target_city: str
    target_lat: float
    target_lon: float
    required_tonnage_t: float
    lift_radius_m: float
    min_reach_m: float
    req_window: ScheduleWindow
    forecast_wind_grade: int
    attachment_query: str
    top_k: int = 5
    relevant_crane_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class ScoredCraneCandidate:
    """Ranked candidate crane with decomposed channel scores and calibrated probability."""

    crane_id: str
    city_code: str
    rated_capacity_at_radius_t: float
    distance_km: float
    raw_capacity_margin: float
    raw_distance_decay: float
    raw_bm25_score: float
    zscore_capacity: float
    zscore_distance: float
    zscore_bm25: float
    rrf_score: float
    ips_weight: float
    fused_score: float
    calibrated_prob: float


@dataclass(frozen=True)
class RetrievalMetrics:
    """Evaluation metrics for a single query with explicit empty-relevant status."""

    query_id: str
    status: str  # OK | EMPTY_RELEVANT | NO_CANDIDATES
    ndcg_at_k: float
    mrr: float
    recall_at_k: float
    relevant_count: int
    returned_count: int


@dataclass(frozen=True)
class RetrievalResponse:
    """Complete retrieval result bound to (epoch_id, config_hash, weather_version)."""

    query_id: str
    epoch_id: int
    config_hash: str
    candidates: tuple[ScoredCraneCandidate, ...]
    blocked_cranes: dict[str, tuple[str, ...]]
    metrics: RetrievalMetrics
    cache_hit: bool = False
    debug_notes: tuple[str, ...] = field(default_factory=tuple)
    weather_version: int = 0
