"""SQLite WAL BEGIN IMMEDIATE optimistic generation switcher and atomic pointer store."""

from __future__ import annotations

from pathlib import Path
import time
from typing import Any

from crane_yard_index.core.yard_wal import (
    atomic_write_json,
    compute_payload_hash,
    open_wal_connection,
    resolve_writable_dir,
)

from .contracts import EpochState, EpochSwitchOutcome, EpochSwitchRequest, StaleEpochError

PROPAGATION_MODULES = (
    "tonnage_postings_seg",
    "jib_lock_tombstone",
    "lift_radius_retriever",
)


class WalEpochStore:
    """Persists monotonic crane dispatch epochs using SQLite WAL BEGIN IMMEDIATE locks."""

    def __init__(self, state_dir: str | Path | None = None) -> None:
        resolution = resolve_writable_dir(state_dir, namespace="crane_yard_index")
        self._state_dir = Path(resolution.resolved_dir)
        self._db_path = self._state_dir / "yard_epochs.sqlite3"
        self._pointer_json_path = self._state_dir / "active_epoch_pointer.json"
        self._init_schema()

    @property
    def state_dir(self) -> Path:
        return self._state_dir

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _init_schema(self) -> None:
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dispatch_epochs (
                        epoch_id INTEGER PRIMARY KEY,
                        config_hash TEXT NOT NULL,
                        source_batch TEXT NOT NULL,
                        action TEXT NOT NULL,
                        parent_epoch_id INTEGER NOT NULL,
                        reverted_to_epoch INTEGER,
                        updated_ts INTEGER NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS epoch_pointer (
                        slot INTEGER PRIMARY KEY CHECK (slot = 1),
                        active_epoch_id INTEGER NOT NULL,
                        config_hash TEXT NOT NULL,
                        updated_ts INTEGER NOT NULL
                    );
                    """
                )
                row = conn.execute("SELECT active_epoch_id FROM epoch_pointer WHERE slot = 1;").fetchone()
                if row is None:
                    now_ts = int(time.time())
                    init_hash = compute_payload_hash({"bootstrap": True})[:16]
                    conn.execute(
                        """
                        INSERT INTO dispatch_epochs (
                            epoch_id, config_hash, source_batch, action, parent_epoch_id, reverted_to_epoch, updated_ts
                        ) VALUES (0, ?, 'bootstrap', 'INIT', 0, NULL, ?);
                        """,
                        (init_hash, now_ts),
                    )
                    conn.execute(
                        """
                        INSERT INTO epoch_pointer (slot, active_epoch_id, config_hash, updated_ts)
                        VALUES (1, 0, ?, ?);
                        """,
                        (init_hash, now_ts),
                    )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def current_state(self) -> EpochState:
        """Read the currently committed active generation state."""
        with open_wal_connection(self._db_path) as conn:
            row = conn.execute(
                """
                SELECT d.epoch_id, d.config_hash, d.source_batch, d.action,
                       d.parent_epoch_id, d.reverted_to_epoch, d.updated_ts
                FROM epoch_pointer p
                JOIN dispatch_epochs d ON d.epoch_id = p.active_epoch_id
                WHERE p.slot = 1;
                """
            ).fetchone()
            assert row is not None
            return EpochState(
                epoch_id=int(row["epoch_id"]),
                config_hash=str(row["config_hash"]),
                source_batch=str(row["source_batch"]),
                action=str(row["action"]),
                parent_epoch_id=int(row["parent_epoch_id"]),
                reverted_to_epoch=(
                    None if row["reverted_to_epoch"] is None else int(row["reverted_to_epoch"])
                ),
                updated_ts=int(row["updated_ts"]),
            )

    def switch_epoch(self, request: EpochSwitchRequest) -> EpochSwitchOutcome:
        """Atomically advance or revert generation inside SQLite BEGIN IMMEDIATE."""
        config_hash = compute_payload_hash(request.config_payload)[:16]
        now_ts = request.timestamp_ts or int(time.time())

        with open_wal_connection(self._db_path) as conn:
            # acquire SQLite write lock before reading active_epoch_id
            conn.execute("BEGIN IMMEDIATE;")
            try:
                ptr = conn.execute(
                    "SELECT active_epoch_id FROM epoch_pointer WHERE slot = 1;"
                ).fetchone()
                assert ptr is not None
                actual_epoch = int(ptr["active_epoch_id"])
                if actual_epoch != request.expected_epoch:
                    conn.execute("ROLLBACK;")
                    raise StaleEpochError(
                        expected_epoch=request.expected_epoch,
                        actual_epoch=actual_epoch,
                    )

                new_epoch_id = actual_epoch + 1
                conn.execute(
                    """
                    INSERT INTO dispatch_epochs (
                        epoch_id, config_hash, source_batch, action, parent_epoch_id, reverted_to_epoch, updated_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        new_epoch_id,
                        config_hash,
                        request.source_batch,
                        request.action,
                        actual_epoch,
                        request.reverted_to_epoch,
                        now_ts,
                    ),
                )
                conn.execute(
                    """
                    UPDATE epoch_pointer
                    SET active_epoch_id = ?, config_hash = ?, updated_ts = ?
                    WHERE slot = 1;
                    """,
                    (new_epoch_id, config_hash, now_ts),
                )
                conn.execute("COMMIT;")
            except StaleEpochError:
                raise
            except Exception:
                conn.execute("ROLLBACK;")
                raise

        new_state = EpochState(
            epoch_id=new_epoch_id,
            config_hash=config_hash,
            source_batch=request.source_batch,
            action=request.action,
            parent_epoch_id=actual_epoch,
            reverted_to_epoch=request.reverted_to_epoch,
            updated_ts=now_ts,
        )
        atomic_write_json(
            self._pointer_json_path,
            {
                "epoch_id": new_state.epoch_id,
                "config_hash": new_state.config_hash,
                "source_batch": new_state.source_batch,
                "action": new_state.action,
                "parent_epoch_id": new_state.parent_epoch_id,
                "reverted_to_epoch": new_state.reverted_to_epoch,
                "updated_ts": new_state.updated_ts,
            },
        )
        return EpochSwitchOutcome(
            previous_epoch=actual_epoch,
            new_state=new_state,
            propagation_targets=PROPAGATION_MODULES,
        )

    def history(self) -> list[dict[str, Any]]:
        """Return ordered generation history from SQLite WAL store."""
        with open_wal_connection(self._db_path) as conn:
            rows = conn.execute(
                """
                SELECT epoch_id, config_hash, source_batch, action,
                       parent_epoch_id, reverted_to_epoch, updated_ts
                FROM dispatch_epochs
                ORDER BY epoch_id ASC;
                """
            ).fetchall()
            return [dict(r) for r in rows]
