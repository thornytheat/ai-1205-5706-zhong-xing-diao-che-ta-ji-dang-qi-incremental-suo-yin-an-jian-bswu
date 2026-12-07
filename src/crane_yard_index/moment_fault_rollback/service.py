"""Public service facade for LMI fault withdrawal and optimistic epoch rollback."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from crane_yard_index.yard_epoch_switcher.service import EpochSwitcherService

from .contracts import RollbackExecutionResult, RollbackManifest
from .fault_reverter import (
    build_rollback_manifest,
    parse_lmi_fault_alert,
    persist_rollback_manifest,
    should_trigger_rollback,
)


class MomentFaultRollbackService:
    """Executes crane LMI fault rollbacks guarded by optimistic generation locks."""

    def __init__(
        self,
        epoch_service: EpochSwitcherService,
        burst_threshold: int = 2,
        state_dir: str | Path | None = None,
    ) -> None:
        self._epoch_service = epoch_service
        self._burst_threshold = burst_threshold
        self._state_dir = state_dir or epoch_service.state_dir
        self._manifests: list[RollbackManifest] = []

    def execute_fault_rollback(
        self,
        raw_alert: dict[str, Any],
        expected_epoch: int,
        config_payload: dict[str, Any],
    ) -> RollbackExecutionResult:
        """Evaluate an LMI fault alert, atomically switch epoch, and write withdrawal manifest."""
        alert = parse_lmi_fault_alert(raw_alert)
        triggered, trigger_reason = should_trigger_rollback(alert, self._burst_threshold)
        if not triggered:
            return RollbackExecutionResult(
                executed=False,
                manifest=None,
                propagation_targets=(),
                reason=trigger_reason,
            )

        enriched_cfg = dict(config_payload)
        enriched_cfg["rollback_alert_id"] = alert.alert_id
        enriched_cfg["grounded_cranes"] = list(alert.crane_ids)

        outcome = self._epoch_service.revert_epoch(
            expected_epoch=expected_epoch,
            target_safe_epoch=alert.target_revert_epoch,
            config_payload=enriched_cfg,
            source_batch=f"rollback:{alert.alert_id}",
            timestamp_ts=alert.detected_ts,
        )
        manifest = build_rollback_manifest(
            alert=alert,
            from_epoch=outcome.previous_epoch,
            new_epoch_id=outcome.new_state.epoch_id,
            config_hash=outcome.new_state.config_hash,
        )
        persist_rollback_manifest(manifest, state_dir=self._state_dir)
        self._manifests.append(manifest)
        return RollbackExecutionResult(
            executed=True,
            manifest=manifest,
            propagation_targets=outcome.propagation_targets,
            reason=trigger_reason,
        )

    def list_manifests(self) -> list[RollbackManifest]:
        """Return all generated rollback manifests in creation order."""
        return list(self._manifests)
