"""SQLite WAL optimistic generation pointer switcher subpackage."""

from .contracts import EpochState, EpochSwitchOutcome, EpochSwitchRequest, StaleEpochError
from .service import EpochSwitcherService

__all__ = [
    "EpochState",
    "EpochSwitchOutcome",
    "EpochSwitchRequest",
    "EpochSwitcherService",
    "StaleEpochError",
]
