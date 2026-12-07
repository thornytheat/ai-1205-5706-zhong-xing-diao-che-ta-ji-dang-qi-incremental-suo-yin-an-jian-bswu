"""Unit tests for boom_fleet_ingest covering  and ."""

from __future__ import annotations

import random
import unittest

from crane_yard_index.boom_fleet_ingest import FleetIngestService, ScheduleWindow


def _make_event(
    event_id: str,
    seq_id: int,
    crane_id: str,
    start_ts: int,
    end_ts: int,
    priority: int,
    status: str = "AVAILABLE",
    event_ts: int = 1764980000,
) -> dict:
    return {
        "event_id": event_id,
        "seq_id": seq_id,
        "crane_id": crane_id,
        "crane_type": "all_terrain",
        "city_code": "SH",
        "yard_lat": 31.23,
        "yard_lon": 121.47,
        "rated_tonnage_t": 500.0,
        "main_boom_m": 84.0,
        "luffing_jib_m": 42.0,
        "load_chart": [[10.0, 500.0], [30.0, 140.0]],
        "attachments": "风电超起 变幅副臂",
        "window": {"start_ts": start_ts, "end_ts": end_ts},
        "status": status,
        "priority": priority,
        "event_ts": event_ts,
        "lmi_cert_expiry_ts": 1766500000,
        "max_wind_grade": 6,
    }


class TestBoomFleetIngest(unittest.TestCase):
    """Independent contract, , and  tests for fleet ingestion."""

    def test_half_open_adjacent_windows_sum_without_overlap(self) -> None:
        # [1000, 2000) and [2000, 3000) are contiguous and non-overlapping
        svc = FleetIngestService()
        events = [
            _make_event("E1", 1, "XCA-500", 1000, 2000, priority=10),
            _make_event("E2", 2, "XCA-500", 2000, 3000, priority=10),
        ]
        res = svc.ingest("b-adj", events)
        self.assertEqual(res.rejected_count, 0)
        self.assertEqual(len(res.conflicts), 0)
        self.assertEqual(res.total_available_seconds_by_crane["XCA-500"], 2000)
        self.assertEqual(len(res.resolved_slices), 2)

    def test_zero_length_and_inverted_intervals_rejected(self) -> None:
        # zero-length [1000, 1000) and inverted [2000, 1500) must be rejected
        svc = FleetIngestService()
        events = [
            _make_event("E-ZERO", 1, "XCA-500", 1000, 1000, priority=10),
            _make_event("E-INV", 2, "XCA-500", 2000, 1500, priority=10),
        ]
        res = svc.ingest("b-bad-win", events)
        self.assertEqual(res.accepted_count, 0)
        self.assertEqual(res.rejected_count, 2)
        self.assertTrue(all(r.reason_code == "INVALID_HALF_OPEN_INTERVAL" for r in res.rejected))

    def test_priority_arbitration_order_invariant(self) -> None:
        # shuffling arrival order must not alter winning slices or conflict records
        base_events = [
            _make_event("E-AVAIL", 1, "SCC-800", 1000, 4000, priority=20, status="AVAILABLE"),
            _make_event("E-LOCK", 2, "SCC-800", 2000, 3000, priority=5, status="DISPATCH_LOCKED"),
            _make_event("E-MAINT", 3, "SCC-800", 2500, 3500, priority=10, status="MAINTENANCE"),
        ]
        svc_fwd = FleetIngestService()
        res_fwd = svc_fwd.ingest("b-fwd", base_events)

        shuffled = list(base_events)
        random.Random(42).shuffle(shuffled)
        svc_shuf = FleetIngestService()
        res_shuf = svc_shuf.ingest("b-shuf", shuffled)

        self.assertEqual(
            [(s.window.start_ts, s.window.end_ts, s.status, s.winning_event_id) for s in res_fwd.resolved_slices],
            [(s.window.start_ts, s.window.end_ts, s.status, s.winning_event_id) for s in res_shuf.resolved_slices],
        )
        self.assertEqual(res_fwd.total_available_seconds_by_crane["SCC-800"], 1500)
        self.assertGreaterEqual(len(res_fwd.conflicts), 2)

    def test_tie_break_by_newer_event_ts_when_priority_equal(self) -> None:
        svc = FleetIngestService()
        events = [
            _make_event("E-OLD", 1, "ZAT-500", 1000, 2500, priority=10, status="AVAILABLE", event_ts=100),
            _make_event("E-NEW", 2, "ZAT-500", 1500, 2500, priority=10, status="GROUNDED", event_ts=200),
        ]
        res = svc.ingest("b-tie", events)
        slices = res.resolved_slices
        self.assertEqual(len(slices), 2)
        self.assertEqual(slices[0].window, ScheduleWindow(1000, 1500))
        self.assertEqual(slices[0].status, "AVAILABLE")
        self.assertEqual(slices[1].window, ScheduleWindow(1500, 2500))
        self.assertEqual(slices[1].status, "GROUNDED")

    def test_invalid_physical_specs_and_missing_city_rejected(self) -> None:
        svc = FleetIngestService()
        bad_ton = _make_event("E-TON", 1, "C1", 100, 200, priority=5)
        bad_ton["rated_tonnage_t"] = -50.0
        bad_city = _make_event("E-CITY", 2, "C2", 100, 200, priority=5)
        bad_city["city_code"] = ""
        res = svc.ingest("b-spec", [bad_ton, bad_city])
        self.assertEqual(res.rejected_count, 2)
        codes = {r.reason_code for r in res.rejected}
        self.assertEqual(codes, {"INVALID_PHYSICAL_SPEC", "MISSING_CITY_CODE"})

    def test_service_summary_and_available_slice_filter(self) -> None:
        svc = FleetIngestService()
        events = [
            _make_event("E1", 1, "C-A", 100, 500, priority=10, status="AVAILABLE"),
            _make_event("E2", 2, "C-B", 100, 500, priority=10, status="MAINTENANCE"),
        ]
        svc.ingest("b-sum", events)
        avail_all = svc.get_available_slices()
        self.assertEqual(len(avail_all), 1)
        self.assertEqual(avail_all[0].crane_id, "C-A")
        summary = svc.summary()
        self.assertEqual(summary["tracked_cranes"], 2)
        self.assertEqual(summary["available_slices"], 1)


if __name__ == "__main__":
    unittest.main()
