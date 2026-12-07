"""Top-level orchestration pipeline connecting all seven crane yard index modules."""

from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
from typing import Any

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow
from crane_yard_index.boom_fleet_ingest.service import FleetIngestService
from crane_yard_index.core.yard_wal import compute_payload_hash, read_json_file
from crane_yard_index.crane_epoch_receipt.service import CraneEpochReceiptService
from crane_yard_index.jib_lock_tombstone.service import SafetyTombstoneService
from crane_yard_index.lift_radius_retriever.contracts import LiftQuery, RetrieverConfig
from crane_yard_index.lift_radius_retriever.service import LiftRadiusRetrieverService
from crane_yard_index.moment_fault_rollback.service import MomentFaultRollbackService
from crane_yard_index.tonnage_postings_seg.contracts import SegmentBuildConfig
from crane_yard_index.tonnage_postings_seg.service import TonnagePostingsService
from crane_yard_index.yard_epoch_switcher.contracts import EpochSwitchOutcome, StaleEpochError
from crane_yard_index.yard_epoch_switcher.service import EpochSwitcherService


def default_project_root() -> Path:
    """Locate repository root relative to package installation."""
    return Path(__file__).resolve().parents[2]


def load_index_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load JSON index configuration with deterministic fallback defaults."""
    target = Path(config_path) if config_path else default_project_root() / "configs" / "crane_index_config.json"
    loaded = read_json_file(target, default={})
    if isinstance(loaded, dict) and loaded:
        return loaded
    return {
        "schema_version": "1.0",
        "tonnage_buckets_t": [50, 100, 200, 350, 500, 800, 1200],
        "boom_tiers_m": [36, 52, 72, 96, 120],
        "jib_tiers_m": [0, 18, 36, 54, 72],
        "bm25": {"k1": 1.4, "b": 0.75},
        "fusion": {
            "rrf_k": 60,
            "ips_gamma": 0.85,
            "weights": {"capacity_margin": 0.45, "distance_decay": 0.30, "attachment_bm25": 0.25},
            "distance_half_life_km": 180.0,
        },
        "safety": {"default_wind_limit_grade": 6, "fault_burst_threshold": 2},
        "calibration": {"softmax_temperature": 1.0},
    }


def _build_segment_config(raw_cfg: dict[str, Any]) -> SegmentBuildConfig:
    bm25 = raw_cfg.get("bm25") or {}
    return SegmentBuildConfig(
        tonnage_buckets_t=tuple(int(x) for x in raw_cfg.get("tonnage_buckets_t", (50, 100, 200, 350, 500, 800, 1200))),
        boom_tiers_m=tuple(int(x) for x in raw_cfg.get("boom_tiers_m", (36, 52, 72, 96, 120))),
        jib_tiers_m=tuple(int(x) for x in raw_cfg.get("jib_tiers_m", (0, 18, 36, 54, 72))),
        bm25_k1=float(bm25.get("k1", 1.4)),
        bm25_b=float(bm25.get("b", 0.75)),
    )


def _build_retriever_config(raw_cfg: dict[str, Any]) -> RetrieverConfig:
    fusion = raw_cfg.get("fusion") or {}
    weights = fusion.get("weights") or {}
    cal = raw_cfg.get("calibration") or {}
    return RetrieverConfig(
        rrf_k=int(fusion.get("rrf_k", 60)),
        ips_gamma=float(fusion.get("ips_gamma", 0.85)),
        weight_capacity=float(weights.get("capacity_margin", 0.45)),
        weight_distance=float(weights.get("distance_decay", 0.30)),
        weight_bm25=float(weights.get("attachment_bm25", 0.25)),
        distance_half_life_km=float(fusion.get("distance_half_life_km", 180.0)),
        softmax_temperature=float(cal.get("softmax_temperature", 1.0)),
    )


def parse_lift_query(raw: dict[str, Any]) -> LiftQuery:
    """Convert raw JSON query dict into a typed LiftQuery contract."""
    return LiftQuery(
        query_id=str(raw.get("query_id", "Q-ANON")),
        target_city=str(raw.get("target_city", "")).strip().upper(),
        target_lat=float(raw["target_lat"]),
        target_lon=float(raw["target_lon"]),
        required_tonnage_t=float(raw["required_tonnage_t"]),
        lift_radius_m=float(raw["lift_radius_m"]),
        min_reach_m=float(raw["min_reach_m"]),
        req_window=ScheduleWindow(
            start_ts=int(raw["req_start_ts"]),
            end_ts=int(raw["req_end_ts"]),
        ),
        forecast_wind_grade=int(raw.get("forecast_wind_grade", 5)),
        attachment_query=str(raw.get("attachment_query", "")),
        top_k=int(raw.get("top_k", 5)),
        relevant_crane_ids=tuple(str(x) for x in raw.get("relevant_crane_ids", ())),
    )


class CraneYardPipeline:
    """Coordinates fleet ingestion, postings indexing, safety gating, epoch switching, and rollback."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        config_path: str | Path | None = None,
    ) -> None:
        self.raw_config = load_index_config(config_path)
        safety_cfg = self.raw_config.get("safety") or {}

        self.ingest_svc = FleetIngestService()
        self.postings_svc = TonnagePostingsService(config=_build_segment_config(self.raw_config))
        self.tombstone_svc = SafetyTombstoneService(
            default_wind_limit=int(safety_cfg.get("default_wind_limit_grade", 6))
        )
        self.epoch_svc = EpochSwitcherService(state_dir=state_dir)
        self.retriever_svc = LiftRadiusRetrieverService(
            postings_service=self.postings_svc,
            tombstone_service=self.tombstone_svc,
            config=_build_retriever_config(self.raw_config),
        )
        self.rollback_svc = MomentFaultRollbackService(
            epoch_service=self.epoch_svc,
            burst_threshold=int(safety_cfg.get("fault_burst_threshold", 2)),
            state_dir=self.epoch_svc.state_dir,
        )
        self.receipt_svc = CraneEpochReceiptService(state_dir=self.epoch_svc.state_dir)

    def propagate_epoch(self, epoch_id: int, config_hash: str) -> None:
        """Propagate (epoch_id, config_hash) to postings, tombstones, and retriever."""
        self.postings_svc.apply_epoch_propagation(epoch_id, config_hash)
        self.tombstone_svc.apply_epoch_propagation(epoch_id, config_hash)
        self.retriever_svc.apply_epoch_propagation(epoch_id, config_hash)
        # Ensure active segment is rebuilt for the new generation from current available slices
        self.postings_svc.build_or_get_segment(
            self.ingest_svc.get_available_slices(),
            epoch_id=epoch_id,
            config_hash=config_hash,
        )

    def ingest_and_publish(
        self,
        batch_id: str,
        raw_events: list[dict[str, Any]],
        expected_epoch: int | None = None,
        timestamp_ts: int = 0,
    ) -> dict[str, Any]:
        """Ingest crane delta events, advance epoch optimistically, propagate, and log receipt."""
        ingest_res = self.ingest_svc.ingest(batch_id=batch_id, raw_events=raw_events)
        current = self.epoch_svc.current_epoch()
        target_expected = current.epoch_id if expected_epoch is None else expected_epoch

        cfg_payload = {
            "base_config": self.raw_config,
            "batch_id": batch_id,
            "accepted": ingest_res.accepted_count,
        }
        outcome: EpochSwitchOutcome = self.epoch_svc.advance_epoch(
            expected_epoch=target_expected,
            config_payload=cfg_payload,
            source_batch=batch_id,
            timestamp_ts=timestamp_ts,
        )
        self.propagate_epoch(outcome.new_state.epoch_id, outcome.new_state.config_hash)
        receipt = self.receipt_svc.record_epoch_switch(outcome)

        return {
            "batch_id": batch_id,
            "accepted_count": ingest_res.accepted_count,
            "rejected_count": ingest_res.rejected_count,
            "conflict_count": len(ingest_res.conflicts),
            "conflicts": [
                {
                    "crane_id": c.crane_id,
                    "winner": c.winner_event_id,
                    "loser": c.loser_event_id,
                    "overlap": [c.overlap_window.start_ts, c.overlap_window.end_ts],
                    "reason": c.reason_code,
                }
                for c in ingest_res.conflicts
            ],
            "epoch_id": outcome.new_state.epoch_id,
            "config_hash": outcome.new_state.config_hash,
            "receipt_hash": receipt.receipt_hash,
            "segment_stats": asdict(self.postings_svc.stats()),
        }

    def apply_safety_rules(self, raw_rules: list[dict[str, Any]], replace: bool = True) -> dict[str, Any]:
        """Register safety grounding rules and report compiled tombstones and overlap conflicts."""
        snap = self.tombstone_svc.register_rules(raw_rules, replace=replace)
        # Clear retriever cache since active tombstones changed within current epoch
        self.retriever_svc.apply_epoch_propagation(
            snap.epoch_id,
            compute_payload_hash({"cfg": snap.config_hash, "snap": snap.snapshot_id})[:16],
        )
        return {
            "snapshot_id": snap.snapshot_id,
            "epoch_id": snap.epoch_id,
            "grounded_cranes": sorted(snap.records_by_crane.keys()),
            "conflict_count": len(snap.conflicts),
            "conflicts": [
                {
                    "crane_id": c.crane_id,
                    "primary_rule": c.primary_rule_id,
                    "overlapping_rule": c.overlapping_rule_id,
                    "overlap": [c.overlap_window.start_ts, c.overlap_window.end_ts],
                    "reason": c.reason_code,
                }
                for c in snap.conflicts
            ],
            "rejected_rules": list(snap.rejected_rules),
        }

    def run_queries(self, raw_queries: list[dict[str, Any]]) -> dict[str, Any]:
        """Execute lift dispatch queries and compute safe aggregated retrieval metrics."""
        responses = []
        metrics_list = []
        for rq in raw_queries:
            query = parse_lift_query(rq)
            resp = self.retriever_svc.retrieve(query)
            metrics_list.append(resp.metrics)
            responses.append(
                {
                    "query_id": resp.query_id,
                    "epoch_id": resp.epoch_id,
                    "config_hash": resp.config_hash,
                    "cache_hit": resp.cache_hit,
                    "candidates": [asdict(c) for c in resp.candidates],
                    "blocked_cranes": {k: list(v) for k, v in resp.blocked_cranes.items()},
                    "metrics": asdict(resp.metrics),
                }
            )
        summary = self.retriever_svc.aggregate_batch_metrics(metrics_list)
        return {"queries": responses, "aggregate_metrics": summary}

    def trigger_lmi_rollback(
        self,
        raw_alert: dict[str, Any],
        expected_epoch: int | None = None,
    ) -> dict[str, Any]:
        """Trigger LMI fault withdrawal, switch epoch optimistically, propagate, and log receipt."""
        current = self.epoch_svc.current_epoch()
        target_expected = current.epoch_id if expected_epoch is None else expected_epoch
        res = self.rollback_svc.execute_fault_rollback(
            raw_alert=raw_alert,
            expected_epoch=target_expected,
            config_payload=self.raw_config,
        )
        if not res.executed or res.manifest is None:
            return {"executed": False, "reason": res.reason}

        # Apply emergency safety rules generated by rollback manifest into M3
        emergency_rules = [item.generated_safety_rule for item in res.manifest.items]
        self.tombstone_svc.register_rules(emergency_rules, replace=False)

        # Propagate new epoch and config_hash to M2/M3/M5
        self.propagate_epoch(res.manifest.new_epoch_id, res.manifest.config_hash)

        # Record rollback receipt in M7
        outcome = EpochSwitchOutcome(
            previous_epoch=res.manifest.from_epoch,
            new_state=self.epoch_svc.current_epoch(),
            propagation_targets=res.propagation_targets,
        )
        receipt = self.receipt_svc.record_epoch_switch(outcome, manifest=res.manifest)
        return {
            "executed": True,
            "reason": res.reason,
            "manifest_id": res.manifest.manifest_id,
            "from_epoch": res.manifest.from_epoch,
            "target_safe_epoch": res.manifest.target_safe_epoch,
            "new_epoch_id": res.manifest.new_epoch_id,
            "config_hash": res.manifest.config_hash,
            "withdrawn_cranes": [item.crane_id for item in res.manifest.items],
            "receipt_hash": receipt.receipt_hash,
        }

    def run_demo(self, sample_dir: str | Path | None = None) -> dict[str, Any]:
        """Run complete end-to-end indexing, safety gating, retrieval, and rollback on sample_data."""
        sdir = Path(sample_dir) if sample_dir else default_project_root() / "sample_data"
        fleet_data = json.loads((sdir / "crane_fleet_events.json").read_text(encoding="utf-8"))
        safety_data = json.loads((sdir / "lmi_safety_rules.json").read_text(encoding="utf-8"))
        query_data = json.loads((sdir / "lift_dispatch_queries.json").read_text(encoding="utf-8"))

        ingest_summary = self.ingest_and_publish(
            batch_id=fleet_data["batch_id"],
            raw_events=fleet_data["events"],
        )
        safety_summary = self.apply_safety_rules(safety_data["safety_rules"], replace=True)
        pre_rollback_search = self.run_queries(query_data["queries"])
        rollback_summary = self.trigger_lmi_rollback(safety_data["fault_alerts"][0])
        post_rollback_search = self.run_queries(query_data["queries"])
        audit = self.receipt_svc.audit_ledger()

        return {
            "mode": "demo",
            "ingest": ingest_summary,
            "safety": safety_summary,
            "pre_rollback_search": pre_rollback_search,
            "rollback": rollback_summary,
            "post_rollback_search": post_rollback_search,
            "ledger_audit": asdict(audit),
        }

    def run_degraded_scenarios(self, sample_dir: str | Path | None = None) -> dict[str, Any]:
        """Exercise dirty/degraded boundary conditions across all 8 TRAP defenses."""
        demo_out = self.run_demo(sample_dir=sample_dir)

        # 1. Stale epoch rejection
        stale_rejected = False
        stale_detail = ""
        try:
            self.ingest_and_publish(
                batch_id="stale-batch",
                raw_events=[],
                expected_epoch=0,
            )
        except StaleEpochError as exc:
            stale_rejected = True
            stale_detail = str(exc)

        # 2. Extreme logits stability vs Decimal oracle
        logits_check = self.retriever_svc.calibrate_logits([500.0, 498.5, -500.0])

        # 3. Malformed half-open interval rejection
        bad_ingest = self.ingest_svc.ingest(
            "degraded-bad-intervals",
            [
                {
                    "event_id": "BAD-ZERO-LEN",
                    "seq_id": 99,
                    "crane_id": "XCA-999",
                    "crane_type": "all_terrain",
                    "city_code": "SH",
                    "yard_lat": 31.2,
                    "yard_lon": 121.4,
                    "rated_tonnage_t": 200,
                    "main_boom_m": 60,
                    "luffing_jib_m": 20,
                    "load_chart": [[10, 200]],
                    "window": {"start_ts": 1000, "end_ts": 1000},
                    "priority": 10,
                    "event_ts": 900,
                    "lmi_cert_expiry_ts": 5000,
                    "max_wind_grade": 6,
                }
            ],
        )

        # 4. Config update cache invalidation
        old_hash = self.retriever_svc.combined_config_hash
        new_hash = self.retriever_svc.update_config(RetrieverConfig(rrf_k=20, ips_gamma=1.1))

        return {
            "mode": "degraded",
            "demo_baseline_epoch": demo_out["rollback"]["new_epoch_id"],
            "stale_epoch_rejected": stale_rejected,
            "stale_epoch_detail": stale_detail,
            "extreme_logits_max_abs_error": logits_check["max_abs_error"],
            "rejected_bad_intervals": [asdict(r) for r in bad_ingest.rejected],
            "config_hash_invalidated": old_hash != new_hash,
            "old_config_hash": old_hash,
            "new_config_hash": new_hash,
            "empty_relevant_query_status": demo_out["post_rollback_search"]["queries"][-1]["metrics"]["status"],
            "ledger_audit": demo_out["ledger_audit"],
        }
