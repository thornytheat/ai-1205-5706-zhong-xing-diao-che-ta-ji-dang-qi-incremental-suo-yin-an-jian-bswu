"""LMI fault evaluation, withdrawal manifest builder, and atomic manifest persistence."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow
from crane_yard_index.core.yard_wal import (
    atomic_write_json,
    compute_payload_hash,
    resolve_writable_dir,
)

from .contracts import CraneRollbackItem, LmiFaultAlert, RollbackManifest


def parse_lmi_fault_alert(raw: dict[str, Any]) -> LmiFaultAlert:
    """Validate and construct an LmiFaultAlert from raw JSON payload."""
    alert_id = str(raw.get("alert_id", "")).strip()
    if not alert_id:
        raise ValueError("alert_id is required")

    win_raw = raw.get("fault_window") or {}
    start_ts = int(win_raw["start_ts"])
    end_ts = int(win_raw["end_ts"])
    if end_ts <= start_ts:
        raise ValueError(f"fault_window must be half-open [start, end), got [{start_ts}, {end_ts})")

    crane_ids = tuple(sorted({str(cid).strip() for cid in raw.get("crane_ids", ()) if str(cid).strip()}))
    if not crane_ids:
        raise ValueError("fault alert must name at least one crane_id")

    return LmiFaultAlert(
        alert_id=alert_id,
        detected_ts=int(raw.get("detected_ts", start_ts)),
        reason_code=str(raw.get("reason_code", "LMI_SENSOR_DRIFT")).strip(),
        crane_ids=crane_ids,
        fault_window=ScheduleWindow(start_ts=start_ts, end_ts=end_ts),
        target_revert_epoch=int(raw.get("target_revert_epoch", 0)),
        severity=str(raw.get("severity", "CRITICAL")).strip().upper(),
    )


def should_trigger_rollback(alert: LmiFaultAlert, burst_threshold: int = 2) -> tuple[bool, str]:
    """Determine whether an alert requires epoch rollback vs localized tombstone only."""
    if alert.severity == "CRITICAL":
        return True, "CRITICAL_LMI_FAULT"
    if len(alert.crane_ids) >= max(1, burst_threshold):
        return True, "FAULT_BURST_THRESHOLD_REACHED"
    return False, "BELOW_ROLLBACK_THRESHOLD"


def build_rollback_manifest(
    alert: LmiFaultAlert,
    from_epoch: int,
    new_epoch_id: int,
    config_hash: str,
) -> RollbackManifest:
    """Build deterministic crane withdrawal manifest and emergency tombstone rules."""
    items: list[CraneRollbackItem] = []
    for crane_id in sorted(alert.crane_ids):
        rule_dict = {
            "rule_id": f"RB-{alert.alert_id}-{crane_id}",
            "crane_id": crane_id,
            "reason_code": alert.reason_code,
            "ground_start_ts": alert.fault_window.start_ts,
            "ground_end_ts": alert.fault_window.end_ts,
            "wind_grade_threshold": 0,
            "severity": 100,
            "source": "lmi_fault_rollback",
        }
        items.append(
            CraneRollbackItem(
                crane_id=crane_id,
                fault_window=alert.fault_window,
                reason_code=alert.reason_code,
                action="WITHDRAW_AND_GROUND",
                generated_safety_rule=rule_dict,
            )
        )

    digest = compute_payload_hash(
        {
            "alert_id": alert.alert_id,
            "from_epoch": from_epoch,
            "new_epoch_id": new_epoch_id,
            "crane_ids": list(alert.crane_ids),
            "config_hash": config_hash,
        }
    )[:12]
    return RollbackManifest(
        manifest_id=f"rbm_e{new_epoch_id}_{digest}",
        alert_id=alert.alert_id,
        from_epoch=from_epoch,
        target_safe_epoch=alert.target_revert_epoch,
        new_epoch_id=new_epoch_id,
        config_hash=config_hash,
        items=tuple(items),
        created_ts=alert.detected_ts,
    )


def persist_rollback_manifest(manifest: RollbackManifest, state_dir: str | Path | None = None) -> Path:
    """Persist rollback manifest atomically under writable state directory."""
    resolution = resolve_writable_dir(state_dir, namespace="crane_yard_index")
    out_path = Path(resolution.resolved_dir) / f"{manifest.manifest_id}.json"
    payload = {
        "manifest_id": manifest.manifest_id,
        "alert_id": manifest.alert_id,
        "from_epoch": manifest.from_epoch,
        "target_safe_epoch": manifest.target_safe_epoch,
        "new_epoch_id": manifest.new_epoch_id,
        "config_hash": manifest.config_hash,
        "created_ts": manifest.created_ts,
        "items": [
            {
                "crane_id": item.crane_id,
                "fault_window": [item.fault_window.start_ts, item.fault_window.end_ts],
                "reason_code": item.reason_code,
                "action": item.action,
                "generated_safety_rule": item.generated_safety_rule,
            }
            for item in manifest.items
        ],
    }
    return atomic_write_json(out_path, payload)
