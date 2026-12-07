"""Unit tests for crane_epoch_receipt covering hash-chain audit and ledger persistence."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest

from crane_yard_index.boom_fleet_ingest import ScheduleWindow
from crane_yard_index.crane_epoch_receipt import CraneEpochReceiptService
from crane_yard_index.moment_fault_rollback import CraneRollbackItem, RollbackManifest
from crane_yard_index.yard_epoch_switcher import EpochState, EpochSwitchOutcome


def _outcome(prev_ep: int, new_ep: int, action: str = "ADVANCE", cfg: str = "h1") -> EpochSwitchOutcome:
    return EpochSwitchOutcome(
        previous_epoch=prev_ep,
        new_state=EpochState(
            epoch_id=new_ep,
            config_hash=cfg,
            source_batch=f"batch-{new_ep}",
            action=action,
            parent_epoch_id=prev_ep,
            reverted_to_epoch=(1 if action == "ROLLBACK" else None),
            updated_ts=1765000000 + new_ep * 10,
        ),
        propagation_targets=("tonnage_postings_seg", "jib_lock_tombstone", "lift_radius_retriever"),
    )


class TestCraneEpochReceipt(unittest.TestCase):
    """Independent tests for SQLite WAL hash-chained receipt ledger."""

    def test_empty_ledger_audit_is_valid(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = CraneEpochReceiptService(state_dir=tmpdir)
            audit = svc.audit_ledger()
            self.assertEqual(audit.total_receipts, 0)
            self.assertTrue(audit.epoch_monotonic)
            self.assertTrue(audit.hash_chain_valid)

    def test_append_advance_and_rollback_receipts_and_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = CraneEpochReceiptService(state_dir=tmpdir)
            r1 = svc.record_epoch_switch(_outcome(0, 1, "ADVANCE", "cfg-1"))
            manifest = RollbackManifest(
                manifest_id="rbm-1",
                alert_id="ALT-1",
                from_epoch=1,
                target_safe_epoch=0,
                new_epoch_id=2,
                config_hash="cfg-2",
                items=(
                    CraneRollbackItem(
                        crane_id="QAY-350-CD05",
                        fault_window=ScheduleWindow(100, 200),
                        reason_code="LMI_DRIFT",
                        action="WITHDRAW_AND_GROUND",
                        generated_safety_rule={},
                    ),
                ),
                created_ts=1765000020,
            )
            r2 = svc.record_epoch_switch(_outcome(1, 2, "ROLLBACK", "cfg-2"), manifest=manifest)
            self.assertEqual(r2.prev_receipt_hash, r1.receipt_hash)
            self.assertEqual(r2.withdrawn_cranes, ("QAY-350-CD05",))

            audit = svc.audit_ledger()
            self.assertEqual(audit.total_receipts, 2)
            self.assertTrue(audit.epoch_monotonic)
            self.assertTrue(audit.hash_chain_valid)
            self.assertEqual(audit.rollback_count, 1)

    def test_atomic_json_ledger_exported_on_every_append(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = CraneEpochReceiptService(state_dir=tmpdir)
            svc.record_epoch_switch(_outcome(0, 1))
            data = json.loads(svc.json_ledger_path.read_text(encoding="utf-8"))
            self.assertEqual(data["total_receipts"], 1)
            self.assertEqual(data["receipts"][0]["epoch_id"], 1)

    def test_tampered_sqlite_receipt_detected_by_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = CraneEpochReceiptService(state_dir=tmpdir)
            svc.record_epoch_switch(_outcome(0, 1))
            svc.record_epoch_switch(_outcome(1, 2))

            db_path = svc.json_ledger_path.parent / "dispatch_receipts.sqlite3"
            conn = sqlite3.connect(str(db_path))
            conn.execute("UPDATE dispatch_receipts SET config_hash = 'tampered' WHERE receipt_seq = 1;")
            conn.commit()
            conn.close()

            audit = svc.audit_ledger()
            self.assertFalse(audit.hash_chain_valid)
            self.assertTrue(any("hash_tamper_at_seq_1" in a for a in audit.anomalies))

    def test_non_monotonic_epoch_detected_by_audit(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = CraneEpochReceiptService(state_dir=tmpdir)
            svc.record_epoch_switch(_outcome(0, 5))
            svc.record_epoch_switch(_outcome(5, 3))
            audit = svc.audit_ledger()
            self.assertFalse(audit.epoch_monotonic)
            self.assertTrue(any("non_monotonic_epoch" in a for a in audit.anomalies))

    def test_list_receipts_preserves_insertion_sequence(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = CraneEpochReceiptService(state_dir=tmpdir)
            svc.record_epoch_switch(_outcome(0, 1))
            svc.record_epoch_switch(_outcome(1, 2))
            svc.record_epoch_switch(_outcome(2, 3))
            receipts = svc.list_receipts()
            self.assertEqual([r.epoch_id for r in receipts], [1, 2, 3])
            self.assertEqual([r.receipt_seq for r in receipts], [1, 2, 3])


if __name__ == "__main__":
    unittest.main()
