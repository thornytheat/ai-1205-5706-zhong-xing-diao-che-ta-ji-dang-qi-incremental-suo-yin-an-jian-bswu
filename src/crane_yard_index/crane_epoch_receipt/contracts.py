"""Data contracts for immutable dispatch generation and rollback receipt ledgers."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ReceiptEntry:
    """Hash-chained ledger receipt for an epoch advance or rollback propagation."""

    receipt_seq: int
    epoch_id: int
    previous_epoch_id: int
    config_hash: str
    action: str
    source_batch: str
    propagated_modules: tuple[str, ...]
    manifest_id: str | None
    withdrawn_cranes: tuple[str, ...]
    prev_receipt_hash: str
    receipt_hash: str
    recorded_ts: int


@dataclass(frozen=True)
class LedgerAuditSummary:
    """Verification report across the full hash-chained receipt ledger."""

    total_receipts: int
    epoch_monotonic: bool
    hash_chain_valid: bool
    latest_epoch_id: int
    latest_receipt_hash: str
    rollback_count: int
    anomalies: tuple[str, ...] = field(default_factory=tuple)
