"""Public service facade for heavy crane fleet incremental stream ingestion."""

from __future__ import annotations

from typing import Any, Iterable

from .contracts import IngestBatchResult, ResolvedScheduleSlice
from .fleet_stream import process_fleet_batch


class FleetIngestService:
    """Stateful facade managing ingested crane schedule slices across batches."""

    def __init__(self) -> None:
        self._batches: list[IngestBatchResult] = []
        self._latest_slices_by_crane: dict[str, list[ResolvedScheduleSlice]] = {}

    def ingest(self, batch_id: str, raw_events: Iterable[dict[str, Any]]) -> IngestBatchResult:
        """Validate, resolve overlaps deterministically, and store resolved slices."""
        result = process_fleet_batch(batch_id=batch_id, raw_events=raw_events)
        self._batches.append(result)
        for sl in result.resolved_slices:
            self._latest_slices_by_crane.setdefault(sl.crane_id, [])
        # Replace slices for cranes present in this batch
        cranes_in_batch = {sl.crane_id for sl in result.resolved_slices}
        for cid in cranes_in_batch:
            self._latest_slices_by_crane[cid] = [
                sl for sl in result.resolved_slices if sl.crane_id == cid
            ]
        return result

    def get_available_slices(self, crane_id: str | None = None) -> list[ResolvedScheduleSlice]:
        """Return currently active AVAILABLE slices, optionally filtered by crane_id."""
        if crane_id is not None:
            return [
                sl for sl in self._latest_slices_by_crane.get(crane_id, ())
                if sl.status == "AVAILABLE"
            ]
        collected: list[ResolvedScheduleSlice] = []
        for cid in sorted(self._latest_slices_by_crane):
            collected.extend(
                sl for sl in self._latest_slices_by_crane[cid] if sl.status == "AVAILABLE"
            )
        return collected

    def summary(self) -> dict[str, Any]:
        """Return structured ingestion telemetry across all processed batches."""
        return {
            "batch_count": len(self._batches),
            "tracked_cranes": len(self._latest_slices_by_crane),
            "available_slices": len(self.get_available_slices()),
            "total_conflicts": sum(len(b.conflicts) for b in self._batches),
            "total_rejected": sum(b.rejected_count for b in self._batches),
        }
