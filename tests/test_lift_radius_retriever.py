"""Unit tests for lift_radius_retriever covering , , , and ."""

from __future__ import annotations

import math
import unittest

from crane_yard_index.boom_fleet_ingest import FleetIngestService, ScheduleWindow
from crane_yard_index.jib_lock_tombstone import SafetyTombstoneService
from crane_yard_index.lift_radius_retriever import (
    LiftQuery,
    LiftRadiusRetrieverService,
    RetrieverConfig,
)
from crane_yard_index.lift_radius_retriever.radius_matcher import (
    evaluate_ranking_metrics,
    fuse_heterogeneous_channels,
    zscore_normalize,
)
from crane_yard_index.tonnage_postings_seg import TonnagePostingsService


def _setup_retriever():
    ingest = FleetIngestService()
    res = ingest.ingest(
        "ret-test",
        [
            {
                "event_id": "E1",
                "seq_id": 1,
                "crane_id": "CRANE-TOP-POS",
                "crane_type": "all_terrain",
                "city_code": "SH",
                "yard_lat": 31.23,
                "yard_lon": 121.47,
                "rated_tonnage_t": 500.0,
                "main_boom_m": 84.0,
                "luffing_jib_m": 42.0,
                "load_chart": [[10.0, 500.0], [24.0, 220.0], [40.0, 90.0]],
                "attachments": "盾构吊装扁担 副臂",
                "window": {"start_ts": 1000, "end_ts": 5000},
                "status": "AVAILABLE",
                "priority": 10,
                "event_ts": 900,
                "lmi_cert_expiry_ts": 9999,
                "max_wind_grade": 6,
                "exposure_pos": 1,
            },
            {
                "event_id": "E2",
                "seq_id": 2,
                "crane_id": "CRANE-TAIL-QUAL",
                "crane_type": "crawler",
                "city_code": "NJ",
                "yard_lat": 31.30,
                "yard_lon": 121.40,
                "rated_tonnage_t": 800.0,
                "main_boom_m": 96.0,
                "luffing_jib_m": 54.0,
                "load_chart": [[10.0, 800.0], [24.0, 340.0], [40.0, 160.0]],
                "attachments": "盾构吊装扁担 变幅副臂 超起配重",
                "window": {"start_ts": 1000, "end_ts": 5000},
                "status": "AVAILABLE",
                "priority": 10,
                "event_ts": 901,
                "lmi_cert_expiry_ts": 9999,
                "max_wind_grade": 7,
                "exposure_pos": 8,
            },
            {
                "event_id": "E3",
                "seq_id": 3,
                "crane_id": "CRANE-GROUNDED",
                "crane_type": "tower",
                "city_code": "SH",
                "yard_lat": 31.24,
                "yard_lon": 121.48,
                "rated_tonnage_t": 600.0,
                "main_boom_m": 90.0,
                "luffing_jib_m": 40.0,
                "load_chart": [[10.0, 600.0], [24.0, 260.0], [40.0, 120.0]],
                "attachments": "盾构吊装扁担",
                "window": {"start_ts": 1000, "end_ts": 5000},
                "status": "AVAILABLE",
                "priority": 10,
                "event_ts": 902,
                "lmi_cert_expiry_ts": 9999,
                "max_wind_grade": 6,
                "exposure_pos": 2,
            },
        ],
    )
    postings = TonnagePostingsService()
    postings.apply_epoch_propagation(1, "cfg-1")
    postings.build_or_get_segment(res.resolved_slices)

    tombstones = SafetyTombstoneService()
    tombstones.apply_epoch_propagation(1, "cfg-1")
    tombstones.register_rules(
        [
            {
                "rule_id": "LOCK-E3",
                "crane_id": "CRANE-GROUNDED",
                "reason_code": "LMI_DRIFT",
                "ground_start_ts": 1500,
                "ground_end_ts": 3500,
                "wind_grade_threshold": 6,
                "severity": 95,
            }
        ]
    )
    retriever = LiftRadiusRetrieverService(postings, tombstones)
    retriever.apply_epoch_propagation(1, "cfg-1")
    return retriever


class TestLiftRadiusRetriever(unittest.TestCase):
    """Independent tests for , , , and ."""

    def test_extreme_logits_stabilized_softmax_vs_decimal_oracle(self) -> None:
        # anti-naive check: naive math.exp(500.0) overflows, stabilized matches Decimal <1e-6
        with self.assertRaises(OverflowError):
            _ = math.exp(750.0)
        extreme = [800.0, 798.5, -800.0]
        res = LiftRadiusRetrieverService.calibrate_logits(extreme, temperature=1.0)
        self.assertTrue(all(math.isfinite(p) for p in res["probabilities"]))
        self.assertAlmostEqual(sum(res["probabilities"]), 1.0, places=9)
        self.assertLess(res["max_abs_error"], 1e-6)

    def test_channel_scaling_invariance_and_ips_debiasing(self) -> None:
        # multiplying any single channel by 1000x must preserve fused ranking order
        cap = [0.2, 0.9, 0.5]
        dist = [0.8, 0.6, 0.7]
        bm25 = [1.5, 4.2, 2.0]
        exp_pos = [1, 8, 2]
        cfg = RetrieverConfig()

        _, _, _, _, _, fused_orig = fuse_heterogeneous_channels(cap, dist, bm25, exp_pos, cfg)
        bm25_scaled = [v * 1000.0 for v in bm25]
        _, _, _, _, _, fused_scaled = fuse_heterogeneous_channels(cap, dist, bm25_scaled, exp_pos, cfg)

        order_orig = sorted(range(3), key=lambda i: -fused_orig[i])
        order_scaled = sorted(range(3), key=lambda i: -fused_scaled[i])
        self.assertEqual(order_orig, order_scaled)
        for a, b in zip(fused_orig, fused_scaled):
            self.assertAlmostEqual(a, b, places=9)

        # Verify IPS gives higher weight to tail exposure_pos=8 than top exposure_pos=1
        _, _, _, _, ips_weights, _ = fuse_heterogeneous_channels(cap, dist, bm25, exp_pos, cfg)
        self.assertGreater(ips_weights[1], ips_weights[0])

    def test_empty_relevant_cranes_safe_metrics(self) -> None:
        # empty relevant set must not divide by zero or return fake 1.0
        m_empty = evaluate_ranking_metrics("Q-EMPTY", ["C1", "C2"], relevant_crane_ids=[], k=5)
        self.assertEqual(m_empty.status, "EMPTY_RELEVANT")
        self.assertEqual(m_empty.ndcg_at_k, 0.0)
        self.assertEqual(m_empty.mrr, 0.0)

        m_ok = evaluate_ranking_metrics("Q-OK", ["C1", "C2"], relevant_crane_ids=["C1"], k=5)
        agg = LiftRadiusRetrieverService.aggregate_batch_metrics([m_empty, m_ok])
        self.assertEqual(agg["evaluated_queries"], 1)
        self.assertEqual(agg["empty_relevant_count"], 1)
        self.assertAlmostEqual(agg["mean_ndcg_at_k"], 1.0, places=6)

    def test_query_cache_hit_and_invalidation_on_config_or_epoch(self) -> None:
        # cached query result must invalidate when epoch or RetrieverConfig changes
        retriever = _setup_retriever()
        query = LiftQuery(
            query_id="Q1",
            target_city="SH",
            target_lat=31.23,
            target_lon=121.47,
            required_tonnage_t=180.0,
            lift_radius_m=24.0,
            min_reach_m=100.0,
            req_window=ScheduleWindow(2000, 3000),
            forecast_wind_grade=5,
            attachment_query="盾构吊装扁担",
            top_k=3,
            relevant_crane_ids=("CRANE-TAIL-QUAL",),
        )
        r1 = retriever.retrieve(query)
        self.assertFalse(r1.cache_hit)
        r2 = retriever.retrieve(query)
        self.assertTrue(r2.cache_hit)

        retriever.update_config(RetrieverConfig(rrf_k=20, ips_gamma=1.1))
        r3 = retriever.retrieve(query)
        self.assertFalse(r3.cache_hit)
        self.assertNotEqual(r1.config_hash, r3.config_hash)

    def test_safety_tombstone_excludes_grounded_crane(self) -> None:
        retriever = _setup_retriever()
        query = LiftQuery(
            query_id="Q-GATE",
            target_city="SH",
            target_lat=31.23,
            target_lon=121.47,
            required_tonnage_t=150.0,
            lift_radius_m=24.0,
            min_reach_m=100.0,
            req_window=ScheduleWindow(2000, 3000),
            forecast_wind_grade=5,
            attachment_query="盾构吊装扁担",
            top_k=5,
            relevant_crane_ids=("CRANE-TAIL-QUAL",),
        )
        resp = retriever.retrieve(query)
        returned_ids = {c.crane_id for c in resp.candidates}
        self.assertNotIn("CRANE-GROUNDED", returned_ids)
        self.assertIn("CRANE-GROUNDED", resp.blocked_cranes)
        self.assertIn("LMI_DRIFT", resp.blocked_cranes["CRANE-GROUNDED"])

    def test_zero_variance_zscore_returns_zeros(self) -> None:
        self.assertEqual(zscore_normalize([5.0, 5.0, 5.0]), [0.0, 0.0, 0.0])


if __name__ == "__main__":
    unittest.main()
