"""Data contracts for SQLite WAL optimistic generation pointer switching."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class StaleEpochError(RuntimeError):
    """Raised when an epoch switch attempts to commit against a stale generation."""

    def __init__(self, expected_epoch: int, actual_epoch: int) -> None:
        self.expected_epoch = expected_epoch
        self.actual_epoch = actual_epoch
        super().__init__(
            f"stale epoch commit rejected: expected={expected_epoch}, actual={actual_epoch}"
        )


@dataclass(frozen=True)
class EpochState:
    """Current active dispatch generation pointer and configuration fingerprint."""

    epoch_id: int
    config_hash: str
    source_batch: str
    action: str
    parent_epoch_id: int
    reverted_to_epoch: int | None
    updated_ts: int


@dataclass(frozen=True)
class EpochSwitchRequest:
    """Optimistic generation switch request guarded by expected_epoch."""

    expected_epoch: int
    config_payload: dict[str, Any]
    source_batch: str
    action: str = "ADVANCE"
    reverted_to_epoch: int | None = None
    timestamp_ts: int = 0


@dataclass(frozen=True)
class EpochSwitchOutcome:
    """Result of an atomic epoch transition and propagation tuple."""

    previous_epoch: int
    new_state: EpochState
    propagation_targets: tuple[str, ...]
