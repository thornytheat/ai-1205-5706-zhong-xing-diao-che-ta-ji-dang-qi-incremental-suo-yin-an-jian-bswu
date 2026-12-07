"""Public service facade for dispatch generation switching and propagation metadata."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .contracts import EpochState, EpochSwitchOutcome, EpochSwitchRequest
from .epoch_router import WalEpochStore


class EpochSwitcherService:
    """Coordinates optimistic generation transitions and downstream propagation tuples."""

    def __init__(self, state_dir: str | Path | None = None) -> None:
        self._store = WalEpochStore(state_dir=state_dir)

    @property
    def state_dir(self) -> Path:
        return self._store.state_dir

    def current_epoch(self) -> EpochState:
        """Return the currently active epoch pointer."""
        return self._store.current_state()

    def advance_epoch(
        self,
        expected_epoch: int,
        config_payload: dict[str, Any],
        source_batch: str,
        timestamp_ts: int = 0,
    ) -> EpochSwitchOutcome:
        """Optimistically advance to the next dispatch epoch."""
        return self._store.switch_epoch(
            EpochSwitchRequest(
                expected_epoch=expected_epoch,
                config_payload=config_payload,
                source_batch=source_batch,
                action="ADVANCE",
                reverted_to_epoch=None,
                timestamp_ts=timestamp_ts,
            )
        )

    def revert_epoch(
        self,
        expected_epoch: int,
        target_safe_epoch: int,
        config_payload: dict[str, Any],
        source_batch: str,
        timestamp_ts: int = 0,
    ) -> EpochSwitchOutcome:
        """Optimistically switch generation pointer as a rollback to a safe baseline."""
        if target_safe_epoch < 0 or target_safe_epoch > expected_epoch:
            raise ValueError(
                f"invalid target_safe_epoch={target_safe_epoch} for expected_epoch={expected_epoch}"
            )
        return self._store.switch_epoch(
            EpochSwitchRequest(
                expected_epoch=expected_epoch,
                config_payload=config_payload,
                source_batch=source_batch,
                action="ROLLBACK",
                reverted_to_epoch=target_safe_epoch,
                timestamp_ts=timestamp_ts,
            )
        )

    def get_history(self) -> list[dict[str, Any]]:
        """List all recorded generation transitions."""
        return self._store.history()
