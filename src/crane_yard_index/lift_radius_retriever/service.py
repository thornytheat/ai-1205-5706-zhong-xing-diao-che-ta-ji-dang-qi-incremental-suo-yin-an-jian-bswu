"""Public service facade for schedule-safe, safety-gated, multi-signal crane retrieval."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

from crane_yard_index.gust_bulletin_ledger.service import WeatherBulletinService
from crane_yard_index.jib_lock_tombstone.service import SafetyTombstoneService
from crane_yard_index.tonnage_postings_seg.contracts import PostingEntry
from crane_yard_index.tonnage_postings_seg.service import TonnagePostingsService

from .contracts import (
    LiftQuery,
    RetrievalMetrics,
    RetrievalResponse,
    RetrieverConfig,
    ScoredCraneCandidate,
)
from .radius_matcher import (
    compute_bm25_score,
    decimal_softmax_oracle,
    evaluate_ranking_metrics,
    fuse_heterogeneous_channels,
    haversine_km,
    stabilized_logsumexp,
    stabilized_softmax,
)


def _compute_retriever_config_hash(config: RetrieverConfig) -> str:
    payload = json.dumps(
        {
            "rrf_k": config.rrf_k,
            "ips_gamma": round(config.ips_gamma, 6),
            "weights": [
                round(config.weight_capacity, 6),
                round(config.weight_distance, 6),
                round(config.weight_bm25, 6),
            ],
            "distance_half_life_km": round(config.distance_half_life_km, 6),
            "softmax_temperature": round(config.softmax_temperature, 6),
        },
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


class LiftRadiusRetrieverService:
    """Executes multi-channel crane search with generation-bound result caching."""

    def __init__(
        self,
        postings_service: TonnagePostingsService,
        tombstone_service: SafetyTombstoneService,
        config: RetrieverConfig | None = None,
        weather_service: WeatherBulletinService | None = None,
    ) -> None:
        self._postings = postings_service
        self._tombstones = tombstone_service
        self._weather = weather_service
        self._config = config or RetrieverConfig()
        self._epoch_id: int = 0
        self._upstream_config_hash: str = "init"
        self._local_config_hash: str = _compute_retriever_config_hash(self._config)
        self._query_cache: dict[tuple[int, str, str], RetrievalResponse] = {}

    @property
    def combined_config_hash(self) -> str:
        raw = f"{self._upstream_config_hash}:{self._local_config_hash}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]

    def apply_epoch_propagation(self, epoch_id: int, config_hash: str) -> None:
        """Bind retriever to new generation and invalidate stale cached query results."""
        if epoch_id != self._epoch_id or config_hash != self._upstream_config_hash:
            self._epoch_id = epoch_id
            self._upstream_config_hash = config_hash
            self._query_cache.clear()

    def update_config(self, new_config: RetrieverConfig) -> str:
        """Update fusion/calibration hyperparameters and clear cached rankings."""
        new_local = _compute_retriever_config_hash(new_config)
        if new_local != self._local_config_hash:
            self._config = new_config
            self._local_config_hash = new_local
            self._query_cache.clear()
        return self.combined_config_hash

    def retrieve(self, query: LiftQuery) -> RetrievalResponse:
        """Retrieve, safety-filter, fuse, calibrate, and evaluate crane candidates."""
        eff_hash = self.combined_config_hash
        weather_ver = self._weather.bulletin_version if self._weather is not None else 0
        q_sig = hashlib.sha256(
            json.dumps(
                {
                    "q": query.query_id,
                    "city": query.target_city,
                    "lat": round(query.target_lat, 6),
                    "lon": round(query.target_lon, 6),
                    "ton": query.required_tonnage_t,
                    "rad": query.lift_radius_m,
                    "reach": query.min_reach_m,
                    "win": [query.req_window.start_ts, query.req_window.end_ts],
                    "wind": query.forecast_wind_grade,
                    "att": query.attachment_query,
                    "k": query.top_k,
                    "rel": list(query.relevant_crane_ids),
                    "wxv": weather_ver,
                },
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()[:16]
        cache_key = (self._epoch_id, eff_hash, q_sig)

        cached = self._query_cache.get(cache_key)
        if cached is not None:
            return RetrievalResponse(
                query_id=cached.query_id,
                epoch_id=cached.epoch_id,
                config_hash=cached.config_hash,
                candidates=cached.candidates,
                blocked_cranes=cached.blocked_cranes,
                metrics=cached.metrics,
                cache_hit=True,
                debug_notes=cached.debug_notes,
                weather_version=cached.weather_version,
            )

        segment = self._postings.get_current_segment()
        if segment is None:
            empty_metrics = evaluate_ranking_metrics(
                query.query_id, (), query.relevant_crane_ids, query.top_k
            )
            return RetrievalResponse(
                query_id=query.query_id,
                epoch_id=self._epoch_id,
                config_hash=eff_hash,
                candidates=(),
                blocked_cranes={},
                metrics=empty_metrics,
                cache_hit=False,
                debug_notes=("NO_ACTIVE_SEGMENT",),
                weather_version=weather_ver,
            )

        # Cross-city physical reach + load-chart filter (city filter is soft via distance score)
        physical_candidates = self._postings.filter_candidates(
            min_tonnage_t=query.required_tonnage_t,
            lift_radius_m=query.lift_radius_m,
            min_reach_m=query.min_reach_m,
            city_code=None,
        )

        eligible: list[tuple[PostingEntry, float, float, float, float]] = []
        blocked_cranes: dict[str, tuple[str, ...]] = {}
        query_tokens = self._postings.tokenize_query(query.attachment_query)

        for entry in physical_candidates:
            # Schedule window containment check [req_start, req_end) <= [avail_start, avail_end)
            if not any(win.contains(query.req_window) for win in entry.available_windows):
                blocked_cranes[entry.crane_id] = ("SCHEDULE_WINDOW_UNAVAILABLE",)
                continue

            # Weather bulletin gate: once a city has any bulletin, resolved station
            # forecasts are authoritative and coverage gaps/emergency stops fail closed.
            wind_grade_for_check = query.forecast_wind_grade
            if self._weather is not None:
                adjudication = self._weather.adjudicate_lift(
                    city_code=query.target_city,
                    req_window=query.req_window,
                    crane_wind_limit=entry.max_wind_grade,
                )
                if adjudication.enforced:
                    if adjudication.blocked:
                        blocked_cranes[entry.crane_id] = adjudication.reason_codes
                        continue
                    if adjudication.max_wind_grade is not None:
                        wind_grade_for_check = adjudication.max_wind_grade

            is_blocked, reasons = self._tombstones.is_crane_blocked(
                crane_id=entry.crane_id,
                req_window=query.req_window,
                forecast_wind_grade=wind_grade_for_check,
                lmi_cert_expiry_ts=entry.lmi_cert_expiry_ts,
                crane_max_wind_grade=entry.max_wind_grade,
            )
            if is_blocked:
                blocked_cranes[entry.crane_id] = reasons
                continue

            cap_t = self._postings.evaluate_capacity_at_radius(entry, query.lift_radius_m)
            cap_margin = (cap_t - query.required_tonnage_t) / max(1.0, query.required_tonnage_t)
            dist_km = haversine_km(query.target_lat, query.target_lon, entry.yard_lat, entry.yard_lon)
            dist_decay = math.exp(-dist_km / max(1.0, self._config.distance_half_life_km))
            bm25 = compute_bm25_score(
                query_tokens,
                entry,
                segment,
                k1=self._postings.config.bm25_k1,
                b=self._postings.config.bm25_b,
            )
            eligible.append((entry, cap_t, dist_km, cap_margin, dist_decay, bm25))  # type: ignore[arg-type]

        if not eligible:
            metrics = evaluate_ranking_metrics(
                query.query_id, (), query.relevant_crane_ids, query.top_k
            )
            resp = RetrievalResponse(
                query_id=query.query_id,
                epoch_id=self._epoch_id,
                config_hash=eff_hash,
                candidates=(),
                blocked_cranes=blocked_cranes,
                metrics=metrics,
                cache_hit=False,
                debug_notes=("NO_ELIGIBLE_CRANES_AFTER_GATING",),
                weather_version=weather_ver,
            )
            self._query_cache[cache_key] = resp
            return resp

        cap_margins = [row[3] for row in eligible]
        dist_decays = [row[4] for row in eligible]
        bm25_scores = [row[5] for row in eligible]
        exposure_positions = [row[0].exposure_pos for row in eligible]

        z_cap, z_dist, z_bm25, rrf_vals, ips_weights, fused_scores = fuse_heterogeneous_channels(
            cap_margins,
            dist_decays,
            bm25_scores,
            exposure_positions,
            self._config,
        )
        probs = stabilized_softmax(fused_scores, temperature=self._config.softmax_temperature)

        scored_items: list[ScoredCraneCandidate] = []
        for idx, row in enumerate(eligible):
            entry, cap_t, dist_km, cap_margin, dist_decay, bm25 = row  # type: ignore[misc]
            scored_items.append(
                ScoredCraneCandidate(
                    crane_id=entry.crane_id,
                    city_code=entry.city_code,
                    rated_capacity_at_radius_t=round(cap_t, 4),
                    distance_km=round(dist_km, 3),
                    raw_capacity_margin=round(cap_margin, 6),
                    raw_distance_decay=round(dist_decay, 6),
                    raw_bm25_score=round(bm25, 6),
                    zscore_capacity=round(z_cap[idx], 6),
                    zscore_distance=round(z_dist[idx], 6),
                    zscore_bm25=round(z_bm25[idx], 6),
                    rrf_score=round(rrf_vals[idx], 6),
                    ips_weight=round(ips_weights[idx], 6),
                    fused_score=round(fused_scores[idx], 6),
                    calibrated_prob=probs[idx],
                )
            )

        scored_items.sort(key=lambda item: (-item.fused_score, item.crane_id))
        top_candidates = tuple(scored_items[: max(1, query.top_k)])
        metrics = evaluate_ranking_metrics(
            query_id=query.query_id,
            ranked_crane_ids=[c.crane_id for c in scored_items],
            relevant_crane_ids=query.relevant_crane_ids,
            k=query.top_k,
        )
        resp = RetrievalResponse(
            query_id=query.query_id,
            epoch_id=self._epoch_id,
            config_hash=eff_hash,
            candidates=top_candidates,
            blocked_cranes=blocked_cranes,
            metrics=metrics,
            cache_hit=False,
            weather_version=weather_ver,
        )
        self._query_cache[cache_key] = resp
        return resp

    @staticmethod
    def aggregate_batch_metrics(metrics_list: list[RetrievalMetrics]) -> dict[str, Any]:
        """Aggregate NDCG@K and MRR excluding EMPTY_RELEVANT queries from denominator."""
        evaluated = [m for m in metrics_list if m.status != "EMPTY_RELEVANT"]
        empty_count = sum(1 for m in metrics_list if m.status == "EMPTY_RELEVANT")
        if not evaluated:
            return {
                "evaluated_queries": 0,
                "empty_relevant_count": empty_count,
                "mean_ndcg_at_k": 0.0,
                "mean_mrr": 0.0,
                "mean_recall_at_k": 0.0,
                "status": "ALL_EMPTY_RELEVANT",
            }
        return {
            "evaluated_queries": len(evaluated),
            "empty_relevant_count": empty_count,
            "mean_ndcg_at_k": round(math.fsum(m.ndcg_at_k for m in evaluated) / len(evaluated), 6),
            "mean_mrr": round(math.fsum(m.mrr for m in evaluated) / len(evaluated), 6),
            "mean_recall_at_k": round(math.fsum(m.recall_at_k for m in evaluated) / len(evaluated), 6),
            "status": "OK",
        }

    @staticmethod
    def calibrate_logits(logits: list[float], temperature: float = 1.0) -> dict[str, Any]:
        """Expose stabilized softmax and Decimal oracle parity check."""
        lse = stabilized_logsumexp(logits)
        probs = stabilized_softmax(logits, temperature=temperature)
        oracle = decimal_softmax_oracle(logits, temperature=temperature)
        max_err = max((abs(a - b) for a, b in zip(probs, oracle)), default=0.0)
        return {
            "logsumexp": lse,
            "probabilities": probs,
            "oracle_probabilities": oracle,
            "max_abs_error": max_err,
        }
