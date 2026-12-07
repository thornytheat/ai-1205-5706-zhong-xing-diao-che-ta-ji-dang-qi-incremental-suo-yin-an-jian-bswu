"""Pure stdlib ThreadingHTTPServer JSON API for crane yard indexing and rollback."""

from __future__ import annotations

import argparse
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import threading
from typing import Any

from crane_yard_index.pipeline import CraneYardPipeline
from crane_yard_index.yard_epoch_switcher.contracts import StaleEpochError

ROUTE_CATALOG = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active epoch check"},
    {"method": "GET", "path": "/routes", "summary": "JSON catalog of available API endpoints"},
    {"method": "POST", "path": "/api/v1/cranes/ingest", "summary": "Ingest fleet events and advance epoch"},
    {"method": "POST", "path": "/api/v1/cranes/safety", "summary": "Register LMI/wind safety grounding rules"},
    {"method": "POST", "path": "/api/v1/cranes/epoch/switch", "summary": "Switch dispatch epoch optimistically"},
    {"method": "GET", "path": "/api/v1/cranes/epoch/current", "summary": "Inspect active epoch and segment stats"},
    {"method": "POST", "path": "/api/v1/cranes/retrieve", "summary": "Retrieve ranked cranes with RRF+Z-score+IPS"},
    {"method": "POST", "path": "/api/v1/cranes/rollback", "summary": "Execute LMI fault withdrawal rollback"},
    {"method": "POST", "path": "/api/v1/cranes/weather/bulletins", "summary": "Ingest weather forecast corrections and retractions"},
    {"method": "POST", "path": "/api/v1/cranes/weather/adjudicate", "summary": "Rule which lift sub-windows current forecasts support"},
    {"method": "GET", "path": "/api/v1/cranes/receipts", "summary": "List and audit hash-chained epoch receipts"},
    {"method": "POST", "path": "/api/v1/cranes/pipeline/demo", "summary": "Run sample_data end-to-end demo"},
]


class CraneApiHandler(BaseHTTPRequestHandler):
    """Thread-safe JSON HTTP handler backed by a shared CraneYardPipeline."""

    protocol_version = "HTTP/1.1"
    server_version = "CraneYardIndex/0.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length", "0")
        try:
            length = int(raw_len)
        except ValueError as exc:
            raise ValueError("invalid Content-Length header") from exc
        if length <= 0:
            return {}
        raw_bytes = self.rfile.read(length)
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    @property
    def pipeline(self) -> CraneYardPipeline:
        return self.server.pipeline  # type: ignore[attr-defined]

    @property
    def lock(self) -> threading.RLock:
        return self.server.state_lock  # type: ignore[attr-defined]

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/healthz":
            with self.lock:
                epoch = self.pipeline.epoch_svc.current_epoch()
            self._send_json(
                HTTPStatus.OK,
                {"status": "ok", "service": "crane-yard-index", "active_epoch": epoch.epoch_id},
            )
            return
        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
            return
        if path == "/api/v1/cranes/epoch/current":
            with self.lock:
                epoch = self.pipeline.epoch_svc.current_epoch()
                seg_stats = asdict(self.pipeline.postings_svc.stats())
            self._send_json(HTTPStatus.OK, {"epoch": asdict(epoch), "segment_stats": seg_stats})
            return
        if path == "/api/v1/cranes/receipts":
            with self.lock:
                receipts = [asdict(r) for r in self.pipeline.receipt_svc.list_receipts()]
                audit = asdict(self.pipeline.receipt_svc.audit_ledger())
            self._send_json(HTTPStatus.OK, {"receipts": receipts, "audit": audit})
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "ROUTE_NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        try:
            payload = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON", "detail": str(exc)})
            return

        with self.lock:
            try:
                if path == "/api/v1/cranes/ingest":
                    batch_id = str(payload.get("batch_id", "api-batch"))
                    events = payload.get("events")
                    if not isinstance(events, list):
                        self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "MISSING_EVENTS_LIST"})
                        return
                    expected = payload.get("expected_epoch")
                    res = self.pipeline.ingest_and_publish(
                        batch_id=batch_id,
                        raw_events=events,
                        expected_epoch=(None if expected is None else int(expected)),
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return

                if path == "/api/v1/cranes/safety":
                    rules = payload.get("safety_rules")
                    if not isinstance(rules, list):
                        self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "MISSING_SAFETY_RULES"})
                        return
                    replace = bool(payload.get("replace", True))
                    self._send_json(HTTPStatus.OK, self.pipeline.apply_safety_rules(rules, replace=replace))
                    return

                if path == "/api/v1/cranes/epoch/switch":
                    expected = int(payload["expected_epoch"])
                    source_batch = str(payload.get("source_batch", "manual-switch"))
                    cfg = payload.get("config_payload") or self.pipeline.raw_config
                    outcome = self.pipeline.epoch_svc.advance_epoch(
                        expected_epoch=expected,
                        config_payload=cfg,
                        source_batch=source_batch,
                    )
                    self.pipeline.propagate_epoch(
                        outcome.new_state.epoch_id,
                        outcome.new_state.config_hash,
                    )
                    receipt = self.pipeline.receipt_svc.record_epoch_switch(outcome)
                    self._send_json(
                        HTTPStatus.OK,
                        {"epoch": asdict(outcome.new_state), "receipt_hash": receipt.receipt_hash},
                    )
                    return

                if path == "/api/v1/cranes/retrieve":
                    queries = payload.get("queries") if "queries" in payload else [payload]
                    if not isinstance(queries, list):
                        self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "INVALID_QUERIES"})
                        return
                    self._send_json(HTTPStatus.OK, self.pipeline.run_queries(queries))
                    return

                if path == "/api/v1/cranes/rollback":
                    alert = payload.get("alert", payload)
                    expected = payload.get("expected_epoch")
                    res = self.pipeline.trigger_lmi_rollback(
                        raw_alert=alert,
                        expected_epoch=(None if expected is None else int(expected)),
                    )
                    self._send_json(HTTPStatus.OK, res)
                    return

                if path == "/api/v1/cranes/weather/bulletins":
                    bulletins = payload.get("bulletins")
                    if not isinstance(bulletins, list):
                        self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "MISSING_BULLETINS_LIST"})
                        return
                    batch_id = str(payload.get("batch_id", "wx-api-batch"))
                    self._send_json(
                        HTTPStatus.OK,
                        self.pipeline.ingest_weather_bulletins(batch_id=batch_id, raw_bulletins=bulletins),
                    )
                    return

                if path == "/api/v1/cranes/weather/adjudicate":
                    city_code = str(payload.get("city_code", "")).strip()
                    if not city_code:
                        self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "MISSING_CITY_CODE"})
                        return
                    limit_raw = payload.get("crane_wind_limit")
                    self._send_json(
                        HTTPStatus.OK,
                        self.pipeline.adjudicate_weather_window(
                            city_code=city_code,
                            req_start_ts=int(payload["req_start_ts"]),
                            req_end_ts=int(payload["req_end_ts"]),
                            crane_wind_limit=(None if limit_raw is None else int(limit_raw)),
                        ),
                    )
                    return

                if path == "/api/v1/cranes/pipeline/demo":
                    self._send_json(HTTPStatus.OK, self.pipeline.run_demo())
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": "ROUTE_NOT_FOUND", "path": path})
            except StaleEpochError as exc:
                self._send_json(
                    HTTPStatus.CONFLICT,
                    {
                        "error": "STALE_EPOCH_CONFLICT",
                        "expected_epoch": exc.expected_epoch,
                        "actual_epoch": exc.actual_epoch,
                        "detail": str(exc),
                    },
                )
            except (KeyError, TypeError, ValueError) as exc:
                self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "VALIDATION_ERROR", "detail": str(exc)})


class CraneHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer holding pipeline and RLock state."""

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: CraneYardPipeline,
    ) -> None:
        self.pipeline = pipeline
        self.state_lock = threading.RLock()
        super().__init__(server_address, CraneApiHandler)


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    state_dir: str | None = None,
    config_path: str | None = None,
) -> CraneHTTPServer:
    """Instantiate a configured CraneHTTPServer ready for serve_forever()."""
    pipeline = CraneYardPipeline(state_dir=state_dir, config_path=config_path)
    return CraneHTTPServer((host, port), pipeline)


def main(argv: list[str] | None = None) -> int:
    """Start the HTTP API server from CLI arguments or environment variables."""
    parser = argparse.ArgumentParser(description="Crane Yard Index HTTP API server")
    parser.add_argument("--host", default=os.environ.get("CRANE_INDEX_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("CRANE_INDEX_PORT", "8000")))
    parser.add_argument("--state-dir", default=os.environ.get("CRANE_INDEX_STATE_DIR"))
    parser.add_argument("--config", default=os.environ.get("CRANE_INDEX_CONFIG"))
    args = parser.parse_args(argv)

    server = create_server(
        host=args.host,
        port=args.port,
        state_dir=args.state_dir,
        config_path=args.config,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
