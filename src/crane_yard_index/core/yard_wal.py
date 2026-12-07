"""SQLite WAL connection management, atomic JSON persistence, and read-only temp fallback."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any, Iterator


@dataclass(frozen=True)
class WritablePathResolution:
    """Resolved writable runtime directory and fallback metadata."""

    requested_dir: str
    resolved_dir: str
    used_fallback: bool
    reason: str


def _probe_dir_writable(candidate: Path) -> bool:
    """Verify directory creation and actual file write capability."""
    try:
        candidate.mkdir(parents=True, exist_ok=True)
        fd, probe_path = tempfile.mkstemp(prefix=".wal_probe_", dir=str(candidate))
        os.close(fd)
        Path(probe_path).unlink(missing_ok=True)
        return True
    except OSError:
        return False


def resolve_writable_dir(
    preferred: str | Path | None = None,
    namespace: str = "crane_yard_index",
) -> WritablePathResolution:
    """Resolve a writable state directory, falling back to system temp on read-only mounts."""
    requested = str(preferred) if preferred is not None else os.environ.get(
        "CRANE_INDEX_STATE_DIR",
        "./.crane_yard_state",
    )
    candidate = Path(requested)
    if _probe_dir_writable(candidate):
        return WritablePathResolution(
            requested_dir=str(candidate),
            resolved_dir=str(candidate.resolve()),
            used_fallback=False,
            reason="preferred_writable",
        )

    fallback_root = Path(tempfile.gettempdir()) / namespace
    fallback_slug = hashlib.sha256(str(candidate).encode("utf-8")).hexdigest()[:12]
    fallback_dir = fallback_root / fallback_slug
    fallback_dir.mkdir(parents=True, exist_ok=True)
    return WritablePathResolution(
        requested_dir=str(candidate),
        resolved_dir=str(fallback_dir.resolve()),
        used_fallback=True,
        reason="readonly_or_unwritable_fallback_to_tmp",
    )


def compute_payload_hash(payload: Any) -> str:
    """Compute canonical deterministic SHA-256 hex digest for JSON-compatible values."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Atomically write JSON payload using same-directory temp file and os.replace."""
    target = Path(target_path)
    resolution = resolve_writable_dir(target.parent)
    resolved_target = Path(resolution.resolved_dir) / target.name
    encoded = json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.stem}_",
        suffix=".tmp",
        dir=str(resolved_target.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, resolved_target)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return resolved_target


def read_json_file(path: str | Path, default: Any = None) -> Any:
    """Read JSON from disk, returning default if file does not exist."""
    target = Path(path)
    if not target.is_file():
        return default
    return json.loads(target.read_text(encoding="utf-8"))


@contextmanager
def open_wal_connection(db_path: str | Path, timeout_sec: float = 5.0) -> Iterator[sqlite3.Connection]:
    """Open an isolated SQLite connection configured with WAL mode and manual transaction control."""
    target = Path(db_path)
    resolution = resolve_writable_dir(target.parent)
    resolved_db = Path(resolution.resolved_dir) / target.name
    conn = sqlite3.connect(
        str(resolved_db),
        timeout=timeout_sec,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute(f"PRAGMA busy_timeout={int(timeout_sec * 1000)};")
        yield conn
    finally:
        conn.close()
