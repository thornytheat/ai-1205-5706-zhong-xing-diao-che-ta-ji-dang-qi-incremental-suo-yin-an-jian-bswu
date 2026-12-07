"""Public service facade for incremental tonnage/boom posting segments and cache control."""

from __future__ import annotations

from typing import Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ResolvedScheduleSlice

from .boom_segment import (
    build_posting_segment,
    compute_segment_config_hash,
    compute_slices_digest,
    interpolate_rated_capacity,
    tokenize_attachment_text,
)
from .contracts import PostingEntry, PostingSegment, SegmentBuildConfig, SegmentStats


class TonnagePostingsService:
    """Manages epoch- and config-hash-bound incremental posting segments."""

    def __init__(self, config: SegmentBuildConfig | None = None) -> None:
        self._config = config or SegmentBuildConfig()
        self._active_epoch_id: int = 0
        self._active_config_hash: str = compute_segment_config_hash(self._config)
        self._segment_cache: dict[tuple[int, str, str], PostingSegment] = {}
        self._current_segment: PostingSegment | None = None
        self._cache_hits = 0
        self._cache_rebuilds = 0
        self._invalidation_reasons: list[str] = []

    @property
    def config(self) -> SegmentBuildConfig:
        return self._config

    @property
    def active_epoch_id(self) -> int:
        return self._active_epoch_id

    @property
    def active_config_hash(self) -> str:
        return self._active_config_hash

    def update_config(self, new_config: SegmentBuildConfig) -> str:
        """Update bucketing/BM25 hyperparameters and invalidate mismatched cached segments."""
        new_hash = compute_segment_config_hash(new_config)
        if new_hash != self._active_config_hash:
            self._invalidation_reasons.append(f"config_changed:{self._active_config_hash}->{new_hash}")
            self._config = new_config
            self._active_config_hash = new_hash
            self._current_segment = None
        return self._active_config_hash

    def apply_epoch_propagation(self, epoch_id: int, config_hash: str | None = None) -> None:
        """Propagate active dispatch generation and config fingerprint from epoch switcher."""
        target_hash = config_hash or compute_segment_config_hash(self._config)
        if epoch_id != self._active_epoch_id or target_hash != self._active_config_hash:
            self._invalidation_reasons.append(
                f"epoch_propagated:e{self._active_epoch_id}/{self._active_config_hash}->e{epoch_id}/{target_hash}"
            )
            self._active_epoch_id = epoch_id
            self._active_config_hash = target_hash
            # refuse stale segment cache when epoch or config hash changes
            if (
                self._current_segment is not None
                and (self._current_segment.epoch_id != epoch_id or self._current_segment.config_hash != target_hash)
            ):
                self._current_segment = None

    def build_or_get_segment(
        self,
        slices: Iterable[ResolvedScheduleSlice],
        epoch_id: int | None = None,
        config_hash: str | None = None,
    ) -> PostingSegment:
        """Return cached segment only if (epoch_id, config_hash, input_digest) all match."""
        slice_list = list(slices)
        eff_epoch = self._active_epoch_id if epoch_id is None else epoch_id
        eff_hash = self._active_config_hash if config_hash is None else config_hash
        input_digest = compute_slices_digest(slice_list)
        cache_key = (eff_epoch, eff_hash, input_digest)

        cached = self._segment_cache.get(cache_key)
        if cached is not None:
            self._cache_hits += 1
            self._current_segment = cached
            return cached

        self._cache_rebuilds += 1
        segment = build_posting_segment(
            slices=slice_list,
            epoch_id=eff_epoch,
            config=self._config,
            config_hash=eff_hash,
        )
        self._segment_cache[cache_key] = segment
        self._current_segment = segment
        return segment

    def get_current_segment(self) -> PostingSegment | None:
        """Return the active posting segment if aligned with current (epoch_id, config_hash)."""
        if self._current_segment is None:
            return None
        if (
            self._current_segment.epoch_id != self._active_epoch_id
            or self._current_segment.config_hash != self._active_config_hash
        ):
            return None
        return self._current_segment

    def filter_candidates(
        self,
        min_tonnage_t: float,
        lift_radius_m: float,
        min_reach_m: float,
        city_code: str | None = None,
    ) -> list[PostingEntry]:
        """Select postings meeting physical reach and interpolated load-chart tonnage."""
        seg = self.get_current_segment()
        if seg is None:
            return []
        matched: list[PostingEntry] = []
        target_city = city_code.strip().upper() if city_code else None
        for cid in sorted(seg.entries_by_crane):
            entry = seg.entries_by_crane[cid]
            if target_city and entry.city_code != target_city:
                continue
            if entry.main_boom_m + entry.luffing_jib_m < min_reach_m:
                continue
            cap_at_radius = interpolate_rated_capacity(entry.load_chart, lift_radius_m)
            if cap_at_radius >= min_tonnage_t:
                matched.append(entry)
        return matched

    @staticmethod
    def evaluate_capacity_at_radius(entry: PostingEntry, radius_m: float) -> float:
        """Public helper exposing load-chart capacity interpolation at a given radius."""
        return interpolate_rated_capacity(entry.load_chart, radius_m)

    @staticmethod
    def tokenize_query(query_text: str) -> tuple[str, ...]:
        """Public helper exposing segment attachment tokenization."""
        return tokenize_attachment_text(query_text)

    def stats(self) -> SegmentStats:
        """Return current segment and cache telemetry."""
        seg = self.get_current_segment()
        return SegmentStats(
            epoch_id=self._active_epoch_id,
            config_hash=self._active_config_hash,
            total_cranes=len(seg.entries_by_crane) if seg else 0,
            total_buckets=len(seg.bucket_postings) if seg else 0,
            total_terms=len(seg.inverted_terms) if seg else 0,
            cache_hits=self._cache_hits,
            cache_rebuilds=self._cache_rebuilds,
            invalidation_reasons=tuple(self._invalidation_reasons[-8:]),
        )
