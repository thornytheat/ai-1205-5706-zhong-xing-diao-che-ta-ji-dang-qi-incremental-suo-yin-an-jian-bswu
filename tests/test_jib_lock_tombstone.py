"""Unit tests for jib_lock_tombstone covering  and ."""

from __future__ import annotations

import unittest

from crane_yard_index.boom_fleet_ingest import ScheduleWindow
from crane_yard_index.jib_lock_tombstone import SafetyTombstoneService


class TestJibLockTombstone(unittest.TestCase):
    """Independent tests for safety grounding tombstones and overlapping windows."""

    def test_overlapping_safety_windows_emit_explicit_conflict(self) -> None:
        # overlapping grounding rules must both be preserved and flagged with conflict markers
        svc = SafetyTombstoneService(default_wind_limit=6)
        snap = svc.register_rules(
            [
                {
                    "rule_id": "LMI-1",
                    "crane_id": "QAY-350",
                    "reason_code": "LMI_EXPIRED",
                    "ground_start_ts": 1000,
                    "ground_end_ts": 2500,
                    "wind_grade_threshold": 5,
                    "severity": 90,
                },
                {
                    "rule_id": "WIND-1",
                    "crane_id": "QAY-350",
                    "reason_code": "HIGH_WIND_LOCK",
                    "ground_start_ts": 2000,
                    "ground_end_ts": 3500,
                    "wind_grade_threshold": 4,
                    "severity": 70,
                },
            ]
        )
        self.assertEqual(len(snap.conflicts), 1)
        self.assertEqual(snap.conflicts[0].overlap_window, ScheduleWindow(2000, 2500))
        self.assertEqual(snap.conflicts[0].reason_code, "OVERLAPPING_SAFETY_WINDOW")

        recs = svc.list_tombstones("QAY-350")
        self.assertEqual(len(recs), 3)
        self.assertEqual(recs[1].reason_codes, ("HIGH_WIND_LOCK", "LMI_EXPIRED"))
        self.assertEqual(recs[1].wind_grade_threshold, 4)

    def test_half_open_boundary_adjacent_request_not_blocked(self) -> None:
        # tombstone [1000, 2000) does not block lift request [2000, 2500)
        svc = SafetyTombstoneService()
        svc.register_rules(
            [
                {
                    "rule_id": "JIB-1",
                    "crane_id": "STC-100",
                    "reason_code": "JIB_LOCK",
                    "ground_start_ts": 1000,
                    "ground_end_ts": 2000,
                    "wind_grade_threshold": 6,
                    "severity": 80,
                }
            ]
        )
        blocked_inside, reasons_inside = svc.is_crane_blocked(
            "STC-100", ScheduleWindow(1800, 2200), forecast_wind_grade=4, lmi_cert_expiry_ts=9999
        )
        self.assertTrue(blocked_inside)
        self.assertIn("JIB_LOCK", reasons_inside)

        blocked_adj, reasons_adj = svc.is_crane_blocked(
            "STC-100", ScheduleWindow(2000, 2500), forecast_wind_grade=4, lmi_cert_expiry_ts=9999
        )
        self.assertFalse(blocked_adj)
        self.assertEqual(reasons_adj, ())

    def test_lmi_cert_expiry_and_wind_grade_gating(self) -> None:
        svc = SafetyTombstoneService(default_wind_limit=6)
        blocked_lmi, reasons_lmi = svc.is_crane_blocked(
            "XCA-500", ScheduleWindow(1000, 2000), forecast_wind_grade=5, lmi_cert_expiry_ts=1900
        )
        self.assertTrue(blocked_lmi)
        self.assertIn("LMI_CERT_EXPIRED_DURING_LIFT", reasons_lmi)

        blocked_wind, reasons_wind = svc.is_crane_blocked(
            "XCA-500",
            ScheduleWindow(1000, 2000),
            forecast_wind_grade=7,
            lmi_cert_expiry_ts=9000,
            crane_max_wind_grade=6,
        )
        self.assertTrue(blocked_wind)
        self.assertIn("WIND_GRADE_EXCEEDS_CRANE_RATING", reasons_wind)

    def test_invalid_half_open_safety_window_rejected(self) -> None:
        svc = SafetyTombstoneService()
        snap = svc.register_rules(
            [
                {
                    "rule_id": "BAD-1",
                    "crane_id": "C1",
                    "ground_start_ts": 2000,
                    "ground_end_ts": 2000,
                }
            ]
        )
        self.assertEqual(len(snap.rejected_rules), 1)
        self.assertEqual(snap.rejected_rules[0][1], "INVALID_HALF_OPEN_SAFETY_WINDOW")

    def test_epoch_propagation_recompiles_tombstone_snapshot(self) -> None:
        # snapshot binds to new (epoch_id, config_hash) on propagation
        svc = SafetyTombstoneService()
        s0 = svc.register_rules(
            [
                {
                    "rule_id": "R1",
                    "crane_id": "C1",
                    "ground_start_ts": 100,
                    "ground_end_ts": 200,
                }
            ]
        )
        s1 = svc.apply_epoch_propagation(epoch_id=4, config_hash="cfg-new-4")
        self.assertNotEqual(s0.snapshot_id, s1.snapshot_id)
        self.assertEqual(s1.epoch_id, 4)
        self.assertEqual(s1.config_hash, "cfg-new-4")

    def test_append_rules_preserves_existing_grounding(self) -> None:
        svc = SafetyTombstoneService()
        svc.register_rules(
            [{"rule_id": "R1", "crane_id": "C1", "ground_start_ts": 100, "ground_end_ts": 200}],
            replace=True,
        )
        svc.register_rules(
            [{"rule_id": "R2", "crane_id": "C2", "ground_start_ts": 300, "ground_end_ts": 400}],
            replace=False,
        )
        self.assertEqual(len(svc.list_tombstones()), 2)


if __name__ == "__main__":
    unittest.main()
