"""Unit tests for yard_epoch_switcher covering SQLite WAL BEGIN IMMEDIATE and ."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import tempfile
import unittest

from crane_yard_index.yard_epoch_switcher import EpochSwitcherService, StaleEpochError


class TestYardEpochSwitcher(unittest.TestCase):
    """Independent tests for optimistic generation switching and WAL persistence."""

    def test_bootstrap_starts_at_epoch_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EpochSwitcherService(state_dir=tmpdir)
            cur = svc.current_epoch()
            self.assertEqual(cur.epoch_id, 0)
            self.assertEqual(cur.action, "INIT")

    def test_advance_epoch_succeeds_and_updates_pointer(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EpochSwitcherService(state_dir=tmpdir)
            out1 = svc.advance_epoch(expected_epoch=0, config_payload={"k1": 1.4}, source_batch="b1")
            self.assertEqual(out1.previous_epoch, 0)
            self.assertEqual(out1.new_state.epoch_id, 1)
            self.assertEqual(
                out1.propagation_targets,
                ("tonnage_postings_seg", "jib_lock_tombstone", "lift_radius_retriever"),
            )
            self.assertEqual(svc.current_epoch().epoch_id, 1)

    def test_stale_epoch_commit_rejected(self) -> None:
        # stale expected_epoch=0 after epoch moved to 1 must fail without overwriting
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EpochSwitcherService(state_dir=tmpdir)
            out1 = svc.advance_epoch(expected_epoch=0, config_payload={"v": 1}, source_batch="b1")
            with self.assertRaises(StaleEpochError) as ctx:
                svc.advance_epoch(expected_epoch=0, config_payload={"v": 999}, source_batch="stale")
            self.assertEqual(ctx.exception.expected_epoch, 0)
            self.assertEqual(ctx.exception.actual_epoch, 1)
            self.assertEqual(svc.current_epoch().config_hash, out1.new_state.config_hash)

    def test_concurrent_writers_only_one_wins_epoch(self) -> None:
        # under concurrent threads targeting expected_epoch=0, exactly 1 succeeds
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EpochSwitcherService(state_dir=tmpdir)

            def try_commit(worker_id: int) -> str:
                try:
                    svc.advance_epoch(
                        expected_epoch=0,
                        config_payload={"worker": worker_id},
                        source_batch=f"w-{worker_id}",
                    )
                    return "COMMITTED"
                except StaleEpochError:
                    return "REJECTED_STALE"

            with ThreadPoolExecutor(max_workers=4) as pool:
                outcomes = list(pool.map(try_commit, range(4)))

            self.assertEqual(outcomes.count("COMMITTED"), 1)
            self.assertEqual(outcomes.count("REJECTED_STALE"), 3)
            self.assertEqual(svc.current_epoch().epoch_id, 1)

    def test_revert_epoch_records_target_and_keeps_monotonic_id(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EpochSwitcherService(state_dir=tmpdir)
            svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            svc.advance_epoch(expected_epoch=1, config_payload={"step": 2}, source_batch="b2")
            rb = svc.revert_epoch(
                expected_epoch=2,
                target_safe_epoch=1,
                config_payload={"step": 1, "rollback": True},
                source_batch="rb-1",
            )
            self.assertEqual(rb.new_state.epoch_id, 3)
            self.assertEqual(rb.new_state.action, "ROLLBACK")
            self.assertEqual(rb.new_state.reverted_to_epoch, 1)
            self.assertEqual(len(svc.get_history()), 4)

    def test_invalid_revert_target_raises_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = EpochSwitcherService(state_dir=tmpdir)
            with self.assertRaises(ValueError):
                svc.revert_epoch(
                    expected_epoch=0,
                    target_safe_epoch=5,
                    config_payload={},
                    source_batch="bad-rb",
                )


if __name__ == "__main__":
    unittest.main()
