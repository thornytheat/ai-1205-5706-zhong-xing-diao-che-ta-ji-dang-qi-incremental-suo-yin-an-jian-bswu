"""Unit tests for moment_fault_rollback covering LMI withdrawal and ."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from crane_yard_index.moment_fault_rollback import MomentFaultRollbackService
from crane_yard_index.yard_epoch_switcher import EpochSwitcherService, StaleEpochError


class TestMomentFaultRollback(unittest.TestCase):
    """Independent tests for LMI fault withdrawal manifests and optimistic rollback."""

    def test_critical_lmi_alert_executes_rollback_and_persists_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            epoch_svc.advance_epoch(expected_epoch=1, config_payload={"step": 2}, source_batch="b2")

            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-ERR-01",
                    "detected_ts": 1765012000,
                    "reason_code": "LMI_CALIBRATION_EXPIRED",
                    "crane_ids": ["QAY-350-CD05", "XCA-1200-SH01"],
                    "fault_window": {"start_ts": 1765010000, "end_ts": 1765065000},
                    "target_revert_epoch": 1,
                    "severity": "CRITICAL",
                },
                expected_epoch=2,
                config_payload={"base": 1},
            )
            self.assertTrue(res.executed)
            self.assertIsNotNone(res.manifest)
            assert res.manifest is not None
            self.assertEqual(res.manifest.from_epoch, 2)
            self.assertEqual(res.manifest.target_safe_epoch, 1)
            self.assertEqual(res.manifest.new_epoch_id, 3)
            self.assertEqual(len(res.manifest.items), 2)

            manifest_file = Path(tmpdir) / f"{res.manifest.manifest_id}.json"
            self.assertTrue(manifest_file.is_file())
            loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
            self.assertEqual(loaded["alert_id"], "LMI-ERR-01")

    def test_below_threshold_non_critical_alert_skips_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=3, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-WARN-01",
                    "detected_ts": 1765012000,
                    "reason_code": "MINOR_DRIFT",
                    "crane_ids": ["QAY-350-CD05"],
                    "fault_window": {"start_ts": 1765010000, "end_ts": 1765020000},
                    "target_revert_epoch": 0,
                    "severity": "WARNING",
                },
                expected_epoch=1,
                config_payload={},
            )
            self.assertFalse(res.executed)
            self.assertEqual(res.reason, "BELOW_ROLLBACK_THRESHOLD")
            self.assertEqual(epoch_svc.current_epoch().epoch_id, 1)

    def test_stale_expected_epoch_rejected_during_rollback(self) -> None:
        # rollback commit with stale expected_epoch must be rejected
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            epoch_svc.advance_epoch(expected_epoch=1, config_payload={"step": 2}, source_batch="b2")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=1, state_dir=tmpdir)
            with self.assertRaises(StaleEpochError):
                rb_svc.execute_fault_rollback(
                    raw_alert={
                        "alert_id": "LMI-STALE",
                        "detected_ts": 1765012000,
                        "reason_code": "LMI_DRIFT",
                        "crane_ids": ["C1"],
                        "fault_window": {"start_ts": 1000, "end_ts": 2000},
                        "target_revert_epoch": 1,
                        "severity": "CRITICAL",
                    },
                    expected_epoch=1,
                    config_payload={},
                )

    def test_burst_threshold_triggers_rollback_even_if_warning(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-BURST",
                    "detected_ts": 1765012000,
                    "reason_code": "SENSOR_BATCH_FAIL",
                    "crane_ids": ["C1", "C2"],
                    "fault_window": {"start_ts": 1000, "end_ts": 2000},
                    "target_revert_epoch": 0,
                    "severity": "WARNING",
                },
                expected_epoch=1,
                config_payload={},
            )
            self.assertTrue(res.executed)
            self.assertEqual(res.reason, "FAULT_BURST_THRESHOLD_REACHED")

    def test_malformed_fault_window_raises_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            rb_svc = MomentFaultRollbackService(epoch_svc, state_dir=tmpdir)
            with self.assertRaises(ValueError):
                rb_svc.execute_fault_rollback(
                    raw_alert={
                        "alert_id": "LMI-BAD-WIN",
                        "crane_ids": ["C1"],
                        "fault_window": {"start_ts": 2000, "end_ts": 2000},
                    },
                    expected_epoch=0,
                    config_payload={},
                )

    def test_generated_safety_rule_covers_withdrawn_cranes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-RULE-CHECK",
                    "detected_ts": 100,
                    "reason_code": "LMI_FAULT",
                    "crane_ids": ["C-Z", "C-A"],
                    "fault_window": {"start_ts": 500, "end_ts": 900},
                    "target_revert_epoch": 0,
                    "severity": "CRITICAL",
                },
                expected_epoch=1,
                config_payload={},
            )
            assert res.manifest is not None
            self.assertEqual([i.crane_id for i in res.manifest.items], ["C-A", "C-Z"])
            self.assertEqual(res.manifest.items[0].generated_safety_rule["ground_end_ts"], 900)
            self.assertEqual(len(rb_svc.list_manifests()), 1)


if __name__ == "__main__":
    unittest.main()
