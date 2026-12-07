"""End-to-end integration tests for pipeline, CLI, HTTP API, and read-only fallback."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from crane_yard_index.core.yard_wal import resolve_writable_dir
from crane_yard_index.pipeline import CraneYardPipeline
from crane_yard_index.server import create_server


class TestPipelineE2E(unittest.TestCase):
    """End-to-end verification of CLI, HTTP server, and cross-module epoch propagation."""

    def test_pipeline_demo_runs_sample_data_and_propagates_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = CraneYardPipeline(state_dir=tmpdir)
            demo = pipe.run_demo()
            self.assertEqual(demo["ingest"]["accepted_count"], 9)
            self.assertGreaterEqual(demo["ingest"]["conflict_count"], 1)
            self.assertEqual(demo["safety"]["conflict_count"], 1)
            self.assertTrue(demo["rollback"]["executed"])
            self.assertEqual(demo["rollback"]["new_epoch_id"], 2)
            self.assertEqual(demo["rollback"]["withdrawn_cranes"], ["QAY-350-CD05"])
            self.assertTrue(demo["ledger_audit"]["hash_chain_valid"])
            self.assertTrue(demo["ledger_audit"]["epoch_monotonic"])
            self.assertEqual(demo["post_rollback_search"]["aggregate_metrics"]["empty_relevant_count"], 1)

    def test_pipeline_degraded_scenarios_pass_all_traps(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = CraneYardPipeline(state_dir=tmpdir)
            deg = pipe.run_degraded_scenarios()
            self.assertTrue(deg["stale_epoch_rejected"])
            self.assertLess(deg["extreme_logits_max_abs_error"], 1e-6)
            self.assertEqual(deg["rejected_bad_intervals"][0]["reason_code"], "INVALID_HALF_OPEN_INTERVAL")
            self.assertTrue(deg["config_hash_invalidated"])
            self.assertEqual(deg["empty_relevant_query_status"], "EMPTY_RELEVANT")

    def test_readonly_directory_falls_back_to_temp_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ro_parent = Path(tmpdir) / "ro_mount"
            ro_parent.mkdir(parents=True, exist_ok=True)
            os.chmod(ro_parent, 0o555)
            try:
                res = resolve_writable_dir(ro_parent / "sub_state", namespace="crane_ro_test")
                if os.geteuid() != 0:
                    self.assertTrue(res.used_fallback)
                    self.assertTrue(Path(res.resolved_dir).is_dir())
            finally:
                os.chmod(ro_parent, 0o755)

    def test_cli_demo_and_degraded_exit_zero_with_json(self) -> None:
        root = Path(__file__).resolve().parents[1]
        env = dict(os.environ)
        env["PYTHONPATH"] = str(root / "src")
        for subcmd in ("demo", "degraded"):
            proc = subprocess.run(
                [sys.executable, "-m", "crane_yard_index.cli", subcmd],
                cwd=str(root),
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            parsed = json.loads(proc.stdout)
            self.assertEqual(parsed["mode"], subcmd)

    def test_http_server_routes_demo_and_stale_epoch_409(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(health["status"], "ok")

                with urlopen(f"http://127.0.0.1:{port}/routes", timeout=5) as resp:
                    routes_body = json.loads(resp.read().decode("utf-8"))
                    self.assertGreaterEqual(len(routes_body["routes"]), 8)

                req_demo = Request(
                    f"http://127.0.0.1:{port}/api/v1/cranes/pipeline/demo",
                    data=b"{}",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_demo, timeout=5) as resp:
                    demo_body = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(demo_body["rollback"]["new_epoch_id"], 2)

                # Stale epoch switch must return HTTP 409 CONFLICT
                req_stale = Request(
                    f"http://127.0.0.1:{port}/api/v1/cranes/epoch/switch",
                    data=json.dumps({"expected_epoch": 0, "source_batch": "stale"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(HTTPError) as http_err:
                    urlopen(req_stale, timeout=5)
                self.assertEqual(http_err.exception.code, 409)
            finally:
                server.shutdown()
                server.server_close()

    def test_http_server_returns_400_on_malformed_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                req = Request(
                    f"http://127.0.0.1:{port}/api/v1/cranes/retrieve",
                    data=b"{not-valid-json",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(HTTPError) as http_err:
                    urlopen(req, timeout=5)
                self.assertEqual(http_err.exception.code, 400)
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
