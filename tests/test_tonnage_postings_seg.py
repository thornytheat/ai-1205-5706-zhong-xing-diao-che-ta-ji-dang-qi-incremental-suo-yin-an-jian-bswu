"""Unit tests for tonnage_postings_seg covering load-chart interpolation and ."""

from __future__ import annotations

import unittest

from crane_yard_index.boom_fleet_ingest import FleetIngestService, ScheduleWindow
from crane_yard_index.tonnage_postings_seg import SegmentBuildConfig, TonnagePostingsService


def _sample_slices():
    ingest = FleetIngestService()
    res = ingest.ingest(
        "seg-test",
        [
            {
                "event_id": "E1",
                "seq_id": 1,
                "crane_id": "XCA-1200-SH01",
                "crane_type": "all_terrain",
                "city_code": "SH",
                "yard_lat": 31.23,
                "yard_lon": 121.47,
                "rated_tonnage_t": 1200.0,
                "main_boom_m": 102.0,
                "luffing_jib_m": 60.0,
                "load_chart": [[10.0, 1200.0], [20.0, 600.0], [40.0, 200.0]],
                "attachments": "风电超起装置 副臂变幅塔臂",
                "window": {"start_ts": 1000, "end_ts": 2000},
                "status": "AVAILABLE",
                "priority": 10,
                "event_ts": 900,
                "lmi_cert_expiry_ts": 9000,
                "max_wind_grade": 6,
            },
            {
                "event_id": "E2",
                "seq_id": 2,
                "crane_id": "XCA-1200-SH01",
                "crane_type": "all_terrain",
                "city_code": "SH",
                "yard_lat": 31.23,
                "yard_lon": 121.47,
                "rated_tonnage_t": 1200.0,
                "main_boom_m": 102.0,
                "luffing_jib_m": 60.0,
                "load_chart": [[10.0, 1200.0], [20.0, 600.0], [40.0, 200.0]],
                "attachments": "风电超起装置 副臂变幅塔臂",
                "window": {"start_ts": 2000, "end_ts": 3000},
                "status": "AVAILABLE",
                "priority": 10,
                "event_ts": 905,
                "lmi_cert_expiry_ts": 9000,
                "max_wind_grade": 6,
            },
        ],
    )
    return res.resolved_slices


class TestTonnagePostingsSeg(unittest.TestCase):
    """Independent tests for inverted postings, load-chart curve, and cache invalidation."""

    def test_contiguous_windows_coalesced_into_single_posting_window(self) -> None:
        svc = TonnagePostingsService()
        seg = svc.build_or_get_segment(_sample_slices(), epoch_id=1)
        entry = seg.entries_by_crane["XCA-1200-SH01"]
        self.assertEqual(entry.available_windows, (ScheduleWindow(1000, 3000),))

    def test_load_chart_linear_interpolation_and_over_radius_zero(self) -> None:
        svc = TonnagePostingsService()
        seg = svc.build_or_get_segment(_sample_slices(), epoch_id=1)
        entry = seg.entries_by_crane["XCA-1200-SH01"]
        self.assertAlmostEqual(svc.evaluate_capacity_at_radius(entry, 15.0), 900.0, places=5)
        self.assertAlmostEqual(svc.evaluate_capacity_at_radius(entry, 30.0), 400.0, places=5)
        self.assertEqual(svc.evaluate_capacity_at_radius(entry, 55.0), 0.0)

    def test_cjk_and_ascii_attachment_tokenization_and_inverted_terms(self) -> None:
        svc = TonnagePostingsService()
        seg = svc.build_or_get_segment(_sample_slices(), epoch_id=1)
        tokens = svc.tokenize_query("风电超起")
        self.assertIn("风电", tokens)
        self.assertIn("超起", tokens)
        self.assertIn("XCA-1200-SH01", seg.inverted_terms["风电"])

    def test_cache_invalidation_on_epoch_and_config_change(self) -> None:
        # changing epoch_id or SegmentBuildConfig hyperparameters must invalidate stale cache
        svc = TonnagePostingsService()
        slices = _sample_slices()
        svc.apply_epoch_propagation(1, "hash-v1")
        seg1 = svc.build_or_get_segment(slices)
        seg1_again = svc.build_or_get_segment(slices)
        self.assertEqual(seg1.segment_id, seg1_again.segment_id)
        self.assertEqual(svc.stats().cache_hits, 1)

        # Updating config hash clears active segment and forces rebuild
        new_cfg = SegmentBuildConfig(tonnage_buckets_t=(100, 400, 800, 1200), bm25_k1=1.8)
        new_hash = svc.update_config(new_cfg)
        self.assertIsNone(svc.get_current_segment())
        seg2 = svc.build_or_get_segment(slices, epoch_id=1, config_hash=new_hash)
        self.assertNotEqual(seg1.config_hash, seg2.config_hash)
        self.assertEqual(svc.stats().cache_rebuilds, 2)

    def test_epoch_propagation_invalidates_mismatched_segment(self) -> None:
        # epoch bump rejects prior epoch segment via get_current_segment()
        svc = TonnagePostingsService()
        slices = _sample_slices()
        svc.apply_epoch_propagation(1, "cfg-a")
        svc.build_or_get_segment(slices)
        self.assertIsNotNone(svc.get_current_segment())

        svc.apply_epoch_propagation(2, "cfg-b")
        self.assertIsNone(svc.get_current_segment())

    def test_filter_candidates_by_tonnage_radius_and_reach(self) -> None:
        svc = TonnagePostingsService()
        svc.apply_epoch_propagation(1, "cfg-1")
        svc.build_or_get_segment(_sample_slices())
        matched = svc.filter_candidates(min_tonnage_t=350.0, lift_radius_m=30.0, min_reach_m=150.0, city_code="SH")
        self.assertEqual(len(matched), 1)
        none_matched = svc.filter_candidates(min_tonnage_t=450.0, lift_radius_m=30.0, min_reach_m=150.0, city_code="SH")
        self.assertEqual(len(none_matched), 0)


if __name__ == "__main__":
    unittest.main()
