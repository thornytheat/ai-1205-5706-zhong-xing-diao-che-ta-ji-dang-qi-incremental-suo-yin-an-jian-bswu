"""SQLite WAL and atomic JSON hash-chained receipt ledger implementation."""

from __future__ import annotations

import json
from pathlib import Path
import time
from typing import Any

from crane_yard_index.core.yard_wal import (
    atomic_write_json,
    compute_payload_hash,
    open_wal_connection,
    resolve_writable_dir,
)

from .contracts import LedgerAuditSummary, ReceiptEntry

GENESIS_HASH = "0" * 64


class WalDispatchLedger:
    """Append-only SQLite WAL receipt ledger with SHA-256 hash chaining."""

    def __init__(self, state_dir: str | Path | None = None) -> None:
        resolution = resolve_writable_dir(state_dir, namespace="crane_yard_index")
        self._state_dir = Path(resolution.resolved_dir)
        self._db_path = self._state_dir / "dispatch_receipts.sqlite3"
        self._json_path = self._state_dir / "dispatch_receipt_ledger.json"
        self._init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    @property
    def json_path(self) -> Path:
        return self._json_path

    def _init_schema(self) -> None:
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dispatch_receipts (
                        receipt_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        epoch_id INTEGER NOT NULL,
                        previous_epoch_id INTEGER NOT NULL,
                        config_hash TEXT NOT NULL,
                        action TEXT NOT NULL,
                        source_batch TEXT NOT NULL,
                        propagated_modules_json TEXT NOT NULL,
                        manifest_id TEXT,
                        withdrawn_cranes_json TEXT NOT NULL,
                        prev_receipt_hash TEXT NOT NULL,
                        receipt_hash TEXT NOT NULL,
                        recorded_ts INTEGER NOT NULL
                    );
                    """
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    @staticmethod
    def _row_to_entry(row: Any) -> ReceiptEntry:
        return ReceiptEntry(
            receipt_seq=int(row["receipt_seq"]),
            epoch_id=int(row["epoch_id"]),
            previous_epoch_id=int(row["previous_epoch_id"]),
            config_hash=str(row["config_hash"]),
            action=str(row["action"]),
            source_batch=str(row["source_batch"]),
            propagated_modules=tuple(json.loads(row["propagated_modules_json"])),
            manifest_id=(None if row["manifest_id"] is None else str(row["manifest_id"])),
            withdrawn_cranes=tuple(json.loads(row["withdrawn_cranes_json"])),
            prev_receipt_hash=str(row["prev_receipt_hash"]),
            receipt_hash=str(row["receipt_hash"]),
            recorded_ts=int(row["recorded_ts"]),
        )

    @staticmethod
    def _compute_entry_hash(
        epoch_id: int,
        previous_epoch_id: int,
        config_hash: str,
        action: str,
        source_batch: str,
        propagated_modules: tuple[str, ...],
        manifest_id: str | None,
        withdrawn_cranes: tuple[str, ...],
        prev_receipt_hash: str,
        recorded_ts: int,
    ) -> str:
        return compute_payload_hash(
            {
                "epoch_id": epoch_id,
                "previous_epoch_id": previous_epoch_id,
                "config_hash": config_hash,
                "action": action,
                "source_batch": source_batch,
                "propagated_modules": list(propagated_modules),
                "manifest_id": manifest_id,
                "withdrawn_cranes": list(withdrawn_cranes),
                "prev_receipt_hash": prev_receipt_hash,
                "recorded_ts": recorded_ts,
            }
        )

    def append_receipt(
        self,
        epoch_id: int,
        previous_epoch_id: int,
        config_hash: str,
        action: str,
        source_batch: str,
        propagated_modules: tuple[str, ...],
        manifest_id: str | None = None,
        withdrawn_cranes: tuple[str, ...] = (),
        recorded_ts: int = 0,
    ) -> ReceiptEntry:
        """Append a hash-chained receipt inside SQLite BEGIN IMMEDIATE and export atomic JSON."""
        ts_val = recorded_ts or int(time.time())
        clean_cranes = tuple(sorted(withdrawn_cranes))

        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                last_row = conn.execute(
                    "SELECT receipt_hash FROM dispatch_receipts ORDER BY receipt_seq DESC LIMIT 1;"
                ).fetchone()
                prev_hash = GENESIS_HASH if last_row is None else str(last_row["receipt_hash"])
                entry_hash = self._compute_entry_hash(
                    epoch_id=epoch_id,
                    previous_epoch_id=previous_epoch_id,
                    config_hash=config_hash,
                    action=action,
                    source_batch=source_batch,
                    propagated_modules=propagated_modules,
                    manifest_id=manifest_id,
                    withdrawn_cranes=clean_cranes,
                    prev_receipt_hash=prev_hash,
                    recorded_ts=ts_val,
                )
                cur = conn.execute(
                    """
                    INSERT INTO dispatch_receipts (
                        epoch_id, previous_epoch_id, config_hash, action, source_batch,
                        propagated_modules_json, manifest_id, withdrawn_cranes_json,
                        prev_receipt_hash, receipt_hash, recorded_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        epoch_id,
                        previous_epoch_id,
                        config_hash,
                        action,
                        source_batch,
                        json.dumps(list(propagated_modules), ensure_ascii=False),
                        manifest_id,
                        json.dumps(list(clean_cranes), ensure_ascii=False),
                        prev_hash,
                        entry_hash,
                        ts_val,
                    ),
                )
                seq_id = int(cur.lastrowid)
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

        entry = ReceiptEntry(
            receipt_seq=seq_id,
            epoch_id=epoch_id,
            previous_epoch_id=previous_epoch_id,
            config_hash=config_hash,
            action=action,
            source_batch=source_batch,
            propagated_modules=propagated_modules,
            manifest_id=manifest_id,
            withdrawn_cranes=clean_cranes,
            prev_receipt_hash=prev_hash,
            receipt_hash=entry_hash,
            recorded_ts=ts_val,
        )
        self._export_ledger_json()
        return entry

    def list_receipts(self) -> list[ReceiptEntry]:
        """Read all recorded receipts ordered by receipt_seq ascending."""
        with open_wal_connection(self._db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM dispatch_receipts ORDER BY receipt_seq ASC;"
            ).fetchall()
            return [self._row_to_entry(r) for r in rows]

    def _export_ledger_json(self) -> Path:
        entries = self.list_receipts()
        payload = {
            "total_receipts": len(entries),
            "receipts": [
                {
                    "receipt_seq": e.receipt_seq,
                    "epoch_id": e.epoch_id,
                    "previous_epoch_id": e.previous_epoch_id,
                    "config_hash": e.config_hash,
                    "action": e.action,
                    "source_batch": e.source_batch,
                    "propagated_modules": list(e.propagated_modules),
                    "manifest_id": e.manifest_id,
                    "withdrawn_cranes": list(e.withdrawn_cranes),
                    "prev_receipt_hash": e.prev_receipt_hash,
                    "receipt_hash": e.receipt_hash,
                    "recorded_ts": e.recorded_ts,
                }
                for e in entries
            ],
        }
        return atomic_write_json(self._json_path, payload)

    def audit(self) -> LedgerAuditSummary:
        """Verify monotonic epoch transitions and unbroken SHA-256 hash chain."""
        entries = self.list_receipts()
        if not entries:
            return LedgerAuditSummary(
                total_receipts=0,
                epoch_monotonic=True,
                hash_chain_valid=True,
                latest_epoch_id=0,
                latest_receipt_hash=GENESIS_HASH,
                rollback_count=0,
                anomalies=(),
            )

        anomalies: list[str] = []
        epoch_monotonic = True
        hash_chain_valid = True
        expected_prev = GENESIS_HASH
        prev_epoch = -1
        rollback_count = 0

        for e in entries:
            if e.action == "ROLLBACK":
                rollback_count += 1
            if e.epoch_id <= prev_epoch:
                epoch_monotonic = False
                anomalies.append(f"non_monotonic_epoch_at_seq_{e.receipt_seq}:{prev_epoch}->{e.epoch_id}")
            prev_epoch = e.epoch_id

            if e.prev_receipt_hash != expected_prev:
                hash_chain_valid = False
                anomalies.append(f"prev_hash_mismatch_at_seq_{e.receipt_seq}")

            recomputed = self._compute_entry_hash(
                epoch_id=e.epoch_id,
                previous_epoch_id=e.previous_epoch_id,
                config_hash=e.config_hash,
                action=e.action,
                source_batch=e.source_batch,
                propagated_modules=e.propagated_modules,
                manifest_id=e.manifest_id,
                withdrawn_cranes=e.withdrawn_cranes,
                prev_receipt_hash=e.prev_receipt_hash,
                recorded_ts=e.recorded_ts,
            )
            if recomputed != e.receipt_hash:
                hash_chain_valid = False
                anomalies.append(f"hash_tamper_at_seq_{e.receipt_seq}")
            expected_prev = e.receipt_hash

        return LedgerAuditSummary(
            total_receipts=len(entries),
            epoch_monotonic=epoch_monotonic,
            hash_chain_valid=hash_chain_valid,
            latest_epoch_id=entries[-1].epoch_id,
            latest_receipt_hash=entries[-1].receipt_hash,
            rollback_count=rollback_count,
            anomalies=tuple(anomalies),
        )
