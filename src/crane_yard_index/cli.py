"""Structured CLI entrypoint for crane yard scheduling, retrieval, and rollback."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from crane_yard_index.pipeline import CraneYardPipeline


def build_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser with demo, degraded, query, and rollback commands."""
    parser = argparse.ArgumentParser(
        prog="crane-yard-index",
        description="Heavy crane schedule incremental indexing, safety gating, and LMI rollback CLI",
    )
    parser.add_argument(
        "--state-dir",
        default=None,
        help="Optional directory for SQLite WAL and atomic JSON state",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Optional path to crane_index_config.json",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser("demo", help="Run full normal pipeline on sample_data")
    demo_p.add_argument("--sample-dir", default=None, help="Override sample_data directory")

    deg_p = sub.add_parser("degraded", help="Run dirty/degraded scenarios across all TRAPs")
    deg_p.add_argument("--sample-dir", default=None, help="Override sample_data directory")

    wx_p = sub.add_parser("weather", help="Run weather forecast correction/retraction scenario")
    wx_p.add_argument("--sample-dir", default=None, help="Override sample_data directory")

    query_p = sub.add_parser("query", help="Index sample fleet and run a single query JSON")
    query_p.add_argument("--query-file", required=True, help="Path to query JSON file")
    query_p.add_argument("--sample-dir", default=None, help="Override sample_data directory")

    rb_p = sub.add_parser("rollback", help="Index sample fleet and trigger LMI fault rollback")
    rb_p.add_argument("--alert-file", default=None, help="Optional fault alert JSON file")
    rb_p.add_argument("--sample-dir", default=None, help="Override sample_data directory")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Execute CLI subcommand and emit structured JSON to stdout."""
    parser = build_parser()
    args = parser.parse_args(argv)

    with tempfile.TemporaryDirectory(prefix="crane_cli_") as tmp_state:
        state_dir = args.state_dir or tmp_state
        pipe = CraneYardPipeline(state_dir=state_dir, config_path=args.config)

        if args.command == "demo":
            result = pipe.run_demo(sample_dir=args.sample_dir)
        elif args.command == "degraded":
            result = pipe.run_degraded_scenarios(sample_dir=args.sample_dir)
        elif args.command == "weather":
            result = pipe.run_weather_scenario(sample_dir=args.sample_dir)
        elif args.command == "query":
            pipe.run_demo(sample_dir=args.sample_dir)
            q_payload = json.loads(Path(args.query_file).read_text(encoding="utf-8"))
            queries = q_payload["queries"] if "queries" in q_payload else [q_payload]
            result = pipe.run_queries(queries)
        elif args.command == "rollback":
            sdir = Path(args.sample_dir) if args.sample_dir else Path(__file__).resolve().parents[2] / "sample_data"
            fleet_data = json.loads((sdir / "crane_fleet_events.json").read_text(encoding="utf-8"))
            safety_data = json.loads((sdir / "lmi_safety_rules.json").read_text(encoding="utf-8"))
            pipe.ingest_and_publish(fleet_data["batch_id"], fleet_data["events"])
            pipe.apply_safety_rules(safety_data["safety_rules"])
            if args.alert_file:
                alert = json.loads(Path(args.alert_file).read_text(encoding="utf-8"))
            else:
                alert = safety_data["fault_alerts"][0]
            result = pipe.trigger_lmi_rollback(alert)
        else:
            parser.error(f"unknown command: {args.command}")
            return 2

    sys.stdout.write(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
