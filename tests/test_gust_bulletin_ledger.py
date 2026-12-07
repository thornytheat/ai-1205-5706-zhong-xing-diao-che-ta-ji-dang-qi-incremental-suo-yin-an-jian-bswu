"""Tests for weather forecast corrections, retractions, emergency stops, and dispatch gating."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.request import Request, urlopen

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow
from crane_yard_index.gust_bulletin_ledger.contracts import (
    REASON_COVERAGE_GAP,
    REASON_WIND_EXCEEDED,
    SEGMENT_COVERAGE_GAP,
    SEGMENT_SUPPORTED,
)
from crane_yard_index.gust_bulletin_ledger.service import WeatherBulletinService
from crane_yard_index.pipeline import CraneYardPipeline
from crane_yard_index.server import create_server

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def _wx(
    bid: str,
    kind: str,
    city: str = "SH",
    start: int = 1000,
    end: int = 2000,
    wind: int | None = None,
    seq: int = 1,
    refs: str | None = None,
    reason: str | None = None,
) -> dict:
    body: dict = {
        "bulletin_id": bid,
        "kind": kind,
        "station_id": "ST-01",
        "city_code": city,
        "target_window": {"start_ts": start, "end_ts": end},
        "issued_seq": seq,
    }
    if wind is not None:
        body["wind_grade"] = wind
    if refs is not None:
        body["references"] = refs
    if reason is not None:
        body["reason_code"] = reason
    return body


class TestWeatherBulletinParsing(unittest.TestCase):
    """Safety intake validation for forecast corrections and retractions."""

    def test_rejects_malformed_bulletins_with_reason_codes(self) -> None:
        svc = WeatherBulletinService()
        res = svc.ingest_bulletins(
            [
                _wx("B-BAD-KIND", "GUESS", wind=5),
                _wx("B-BAD-WIN", "FORECAST", start=2000, end=2000, wind=5),
                _wx("B-NO-WIND", "FORECAST"),
                _wx("B-WIND-RANGE", "FORECAST", wind=99),
                _wx("B-NO-REF", "CORRECTION", wind=6),
                _wx("B-NO-REF2", "RETRACTION"),
                _wx("B-NO-CITY", "FORECAST", city="", wind=5),
                _wx("B-NO-SEQ", "FORECAST", wind=5, seq=None),  # type: ignore[arg-type]
            ]
        )
        self.assertEqual(res.accepted_count, 0)
        self.assertEqual(res.rejected_count, 8)
        self.assertEqual(
            [r.reason_code for r in res.rejected],
            [
                "INVALID_BULLETIN_KIND",
                "INVALID_HALF_OPEN_BULLETIN_WINDOW",
                "INVALID_WIND_GRADE",
                "INVALID_WIND_GRADE",
                "MISSING_REFERENCE",
                "MISSING_REFERENCE",
                "MISSING_CITY_CODE",
                "INVALID_ISSUED_SEQ",
            ],
        )
        # No accepted bulletin -> version stays put, nothing to invalidate.
        self.assertEqual(svc.bulletin_version, 0)

    def test_rejects_duplicate_bulletin_id(self) -> None:
        svc = WeatherBulletinService()
        first = svc.ingest_bulletins([_wx("B-1", "FORECAST", wind=5, seq=1)])
        second = svc.ingest_bulletins([_wx("B-1", "FORECAST", wind=9, seq=2)])
        self.assertEqual(first.accepted_count, 1)
        self.assertEqual(second.accepted_count, 0)
        self.assertEqual(second.rejected[0].reason_code, "DUPLICATE_BULLETIN_ID")
        snap = svc.snapshot_for_city("SH")
        self.assertEqual(snap.wind_segments[0].wind_grade, 5)


class TestOrderIndependentResolution(unittest.TestCase):
    """Late old forecast records must not overwrite effective corrections."""

    def test_late_old_forecast_cannot_overwrite_effective_correction(self) -> None:
        svc = WeatherBulletinService()
        # Correction arrives first, referencing a forecast that has not arrived yet.
        svc.ingest_bulletins([_wx("C-1", "CORRECTION", wind=8, seq=2, refs="F-1")])
        # The old forecast record arrives late and must not clobber the correction.
        svc.ingest_bulletins([_wx("F-1", "FORECAST", wind=5, seq=1)])
        snap = svc.snapshot_for_city("SH")
        self.assertEqual(len(snap.wind_segments), 1)
        self.assertEqual(snap.wind_segments[0].wind_grade, 8)
        self.assertEqual(snap.wind_segments[0].source_bulletin_id, "C-1")

    def test_late_routine_record_loses_to_newer_issued_seq(self) -> None:
        svc = WeatherBulletinService()
        svc.ingest_bulletins([_wx("F-NEW", "FORECAST", wind=6, seq=10)])
        svc.ingest_bulletins([_wx("F-OLD", "FORECAST", wind=9, seq=3)])
        snap = svc.snapshot_for_city("SH")
        self.assertEqual(len(snap.wind_segments), 1)
        self.assertEqual(snap.wind_segments[0].source_bulletin_id, "F-NEW")

    def test_resolution_independent_of_arrival_order(self) -> None:
        bulletins = [
            _wx("F-1", "FORECAST", start=0, end=100, wind=5, seq=1),
            _wx("C-1", "CORRECTION", start=40, end=70, wind=8, seq=2, refs="F-1"),
            _wx("C-2", "CORRECTION", start=50, end=60, wind=4, seq=3, refs="C-1"),
            _wx("R-1", "RETRACTION", start=80, end=90, seq=4, refs="F-1"),
        ]
        svc_a = WeatherBulletinService()
        svc_a.ingest_bulletins(bulletins)
        svc_b = WeatherBulletinService()
        svc_b.ingest_bulletins(list(reversed(bulletins)))
        svc_c = WeatherBulletinService()
        for one in bulletins:  # one-by-one trickle
            svc_c.ingest_bulletins([one])
        snap_a = svc_a.snapshot_for_city("SH")
        snap_b = svc_b.snapshot_for_city("SH")
        snap_c = svc_c.snapshot_for_city("SH")
        self.assertEqual(snap_a.wind_segments, snap_b.wind_segments)
        self.assertEqual(snap_a.wind_segments, snap_c.wind_segments)
        grades = [(s.window.start_ts, s.window.end_ts, s.wind_grade) for s in snap_a.wind_segments]
        self.assertEqual(
            grades,
            [(0, 40, 5), (40, 50, 8), (50, 60, 4), (60, 70, 8), (70, 80, 5), (90, 100, 5)],
        )


class TestEmergencyStopLane(unittest.TestCase):
    """Un-cancelled emergency stops stay effective across routine rule refreshes."""

    def test_emergency_stop_survives_routine_refresh_until_cancelled(self) -> None:
        svc = WeatherBulletinService()
        svc.ingest_bulletins([_wx("F-1", "FORECAST", wind=4, seq=1)])
        svc.ingest_bulletins(
            [_wx("E-1", "EMERGENCY_STOP", start=1200, end=1800, seq=2, reason="TYPHOON_EMERGENCY_STOP")]
        )
        # Routine refresh of the whole horizon must not cancel the emergency stop.
        svc.ingest_bulletins([_wx("F-2", "FORECAST", wind=3, seq=3)])
        mid = svc.adjudicate_lift("SH", ScheduleWindow(1300, 1400), crane_wind_limit=6)
        self.assertTrue(mid.blocked)
        self.assertEqual(mid.reason_codes, ("TYPHOON_EMERGENCY_STOP",))
        # Cancel (销号) the stop: dispatch becomes possible again.
        svc.ingest_bulletins([_wx("E-1-CXL", "EMERGENCY_CANCEL", start=1200, end=1800, seq=4, refs="E-1")])
        after = svc.adjudicate_lift("SH", ScheduleWindow(1300, 1400), crane_wind_limit=6)
        self.assertFalse(after.blocked)
        self.assertEqual(after.max_wind_grade, 3)

    def test_routine_retraction_cannot_cancel_emergency_stop(self) -> None:
        svc = WeatherBulletinService()
        svc.ingest_bulletins([_wx("E-1", "EMERGENCY_STOP", seq=1, reason="LIGHTNING_STOP")])
        # A wind-lane retraction referencing the stop is ignored cross-lane.
        svc.ingest_bulletins([_wx("R-X", "RETRACTION", seq=2, refs="E-1")])
        adj = svc.adjudicate_lift("SH", ScheduleWindow(1100, 1200), crane_wind_limit=6)
        self.assertTrue(adj.blocked)
        self.assertEqual(adj.reason_codes, ("LIGHTNING_STOP",))


class TestCorrectionRestoreAndRetractionGap(unittest.TestCase):
    """Wind-safe corrections restore schedules; retractions fail closed on gaps."""

    def test_safe_wind_correction_restores_schedule_promptly(self) -> None:
        svc = WeatherBulletinService()
        svc.ingest_bulletins([_wx("F-1", "FORECAST", wind=9, seq=1)])
        blocked = svc.adjudicate_lift("SH", ScheduleWindow(1000, 2000), crane_wind_limit=6)
        self.assertTrue(blocked.blocked)
        self.assertEqual(blocked.reason_codes, (REASON_WIND_EXCEEDED,))
        svc.ingest_bulletins([_wx("C-1", "CORRECTION", wind=4, seq=2, refs="F-1")])
        restored = svc.adjudicate_lift("SH", ScheduleWindow(1000, 2000), crane_wind_limit=6)
        self.assertFalse(restored.blocked)
        self.assertEqual(restored.max_wind_grade, 4)
        self.assertEqual(restored.segments[0].source_bulletin_id, "C-1")

    def test_retraction_blocks_lift_spanning_coverage_gap(self) -> None:
        svc = WeatherBulletinService()
        svc.ingest_bulletins([_wx("F-1", "FORECAST", start=0, end=100, wind=5, seq=1)])
        svc.ingest_bulletins([_wx("R-1", "RETRACTION", start=40, end=70, seq=2, refs="F-1")])
        spanning = svc.adjudicate_lift("SH", ScheduleWindow(30, 80), crane_wind_limit=6)
        self.assertTrue(spanning.blocked)
        self.assertEqual(spanning.reason_codes, (REASON_COVERAGE_GAP,))
        states = [(s.window.start_ts, s.window.end_ts, s.state) for s in spanning.segments]
        self.assertEqual(states, [(30, 40, SEGMENT_SUPPORTED), (40, 70, SEGMENT_COVERAGE_GAP), (70, 80, SEGMENT_SUPPORTED)])
        # A lift fully inside the surviving coverage is still dispatchable.
        inside = svc.adjudicate_lift("SH", ScheduleWindow(10, 30), crane_wind_limit=6)
        self.assertFalse(inside.blocked)

    def test_gate_not_enforced_without_any_bulletin(self) -> None:
        svc = WeatherBulletinService()
        adj = svc.adjudicate_lift("SH", ScheduleWindow(0, 100), crane_wind_limit=6)
        self.assertFalse(adj.enforced)
        self.assertFalse(adj.blocked)


class TestCrossForecastAdjudication(unittest.TestCase):
    """The system rules which periods the original forecast still supports."""

    def test_adjudication_reports_supported_subwindows_of_original_forecast(self) -> None:
        svc = WeatherBulletinService()
        svc.ingest_bulletins([_wx("F-1", "FORECAST", start=0, end=200, wind=5, seq=1)])
        svc.ingest_bulletins([_wx("C-1", "CORRECTION", start=50, end=150, wind=7, seq=2, refs="F-1")])
        adj = svc.adjudicate_lift("SH", ScheduleWindow(0, 200), crane_wind_limit=6)
        support = [(s.window.start_ts, s.window.end_ts, s.source_bulletin_id, s.wind_grade) for s in adj.segments]
        self.assertEqual(
            support,
            [(0, 50, "F-1", 5), (50, 150, "C-1", 7), (150, 200, "F-1", 5)],
        )
        # Original forecast still supports [0,50) and [150,200); correction governs [50,150).
        self.assertTrue(adj.blocked)  # 7 > limit 6 inside the corrected sub-window
        self.assertEqual(adj.reason_codes, (REASON_WIND_EXCEEDED,))
        self.assertEqual(adj.max_wind_grade, 7)


class _PipelineFixture(unittest.TestCase):
    """Shared pipeline setup: sample fleet + safety rules indexed."""

    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)
        self.pipe = CraneYardPipeline(state_dir=self._tmpdir.name)
        fleet = json.loads((SAMPLE_DIR / "crane_fleet_events.json").read_text(encoding="utf-8"))
        safety = json.loads((SAMPLE_DIR / "lmi_safety_rules.json").read_text(encoding="utf-8"))
        self.pipe.ingest_and_publish(fleet["batch_id"], fleet["events"])
        self.pipe.apply_safety_rules(safety["safety_rules"], replace=True)
        self.wx = json.loads((SAMPLE_DIR / "weather_bulletins.json").read_text(encoding="utf-8"))
        self.sh_query = next(q for q in self.wx["scenario_queries"] if q["query_id"] == "Q-WX-SH-01")
        self.bj_query = next(q for q in self.wx["scenario_queries"] if q["query_id"] == "Q-WX-BJ-01")

    def _batch(self, batch_id: str) -> list[dict]:
        return next(b["bulletins"] for b in self.wx["bulletin_batches"] if b["batch_id"] == batch_id)

    def _query(self, raw: dict) -> dict:
        return self.pipe.run_queries([raw])["queries"][0]


class TestDispatchQueryIntegration(_PipelineFixture):
    """Dispatch queries expose dispatchable vehicles, safety version, and blocking basis."""

    def test_query_response_carries_safety_version_and_blocking_basis(self) -> None:
        self.pipe.ingest_weather_bulletins("wx-routine-1", self._batch("wx-routine-1"))
        resp = self._query(self.sh_query)
        self.assertEqual(resp["weather_version"], 1)
        candidate_ids = {c["crane_id"] for c in resp["candidates"]}
        self.assertIn("XCA-1200-SH01", candidate_ids)
        self.assertIn("QUY-400-SH07", candidate_ids)

        self.pipe.ingest_weather_bulletins("wx-correction-high", self._batch("wx-correction-high"))
        blocked = self._query(self.sh_query)
        self.assertEqual(blocked["weather_version"], 2)
        self.assertNotIn("XCA-1200-SH01", {c["crane_id"] for c in blocked["candidates"]})
        self.assertEqual(blocked["blocked_cranes"]["XCA-1200-SH01"], [REASON_WIND_EXCEEDED])
        self.assertEqual(blocked["blocked_cranes"]["QUY-400-SH07"], [REASON_WIND_EXCEEDED])

    def test_stale_query_results_cannot_dispatch_after_rule_update(self) -> None:
        self.pipe.ingest_weather_bulletins("wx-routine-1", self._batch("wx-routine-1"))
        first = self._query(self.sh_query)
        second = self._query(self.sh_query)
        self.assertFalse(first["cache_hit"])
        self.assertTrue(second["cache_hit"])  # warm cache under version 1

        self.pipe.ingest_weather_bulletins("wx-correction-high", self._batch("wx-correction-high"))
        third = self._query(self.sh_query)
        self.assertFalse(third["cache_hit"])  # stale cached result not reused
        self.assertNotEqual(third["weather_version"], second["weather_version"])
        self.assertEqual(third["candidates"], [])

    def test_safe_correction_restores_and_late_old_record_is_ignored(self) -> None:
        self.pipe.ingest_weather_bulletins("wx-routine-1", self._batch("wx-routine-1"))
        self.pipe.ingest_weather_bulletins("wx-correction-high", self._batch("wx-correction-high"))
        self.assertEqual(self._query(self.sh_query)["candidates"], [])

        self.pipe.ingest_weather_bulletins("wx-correction-low", self._batch("wx-correction-low"))
        restored = self._query(self.sh_query)
        self.assertIn("XCA-1200-SH01", {c["crane_id"] for c in restored["candidates"]})

        # Late old forecast (wind 7, lower issued_seq) must not overwrite corrections.
        self.pipe.ingest_weather_bulletins("wx-late-old", self._batch("wx-late-old"))
        after_late = self._query(self.sh_query)
        self.assertIn("XCA-1200-SH01", {c["crane_id"] for c in after_late["candidates"]})
        adj = self.pipe.adjudicate_weather_window("SH", self.sh_query["req_start_ts"], self.sh_query["req_end_ts"])
        self.assertEqual(adj["max_wind_grade"], 5)
        self.assertNotIn("WX-SH-0999", {s["source_bulletin_id"] for s in adj["segments"]})

    def test_emergency_stop_survives_refresh_and_cancel_restores(self) -> None:
        self.pipe.ingest_weather_bulletins("wx-routine-1", self._batch("wx-routine-1"))
        self.pipe.ingest_weather_bulletins("wx-emergency-stop", self._batch("wx-emergency-stop"))
        stopped = self._query(self.sh_query)
        self.assertEqual(stopped["blocked_cranes"].get("XCA-1200-SH01"), ["TYPHOON_EMERGENCY_STOP"])

        self.pipe.ingest_weather_bulletins("wx-routine-refresh", self._batch("wx-routine-refresh"))
        still_stopped = self._query(self.sh_query)
        self.assertEqual(still_stopped["blocked_cranes"].get("XCA-1200-SH01"), ["TYPHOON_EMERGENCY_STOP"])

        self.pipe.ingest_weather_bulletins("wx-emergency-cancel", self._batch("wx-emergency-cancel"))
        restored = self._query(self.sh_query)
        self.assertIn("XCA-1200-SH01", {c["crane_id"] for c in restored["candidates"]})

    def test_retraction_stops_lift_even_when_just_dispatchable(self) -> None:
        self.pipe.ingest_weather_bulletins("wx-routine-1", self._batch("wx-routine-1"))
        warm = self._query(self.bj_query)
        self.assertIn("STC-100-BJ06", {c["crane_id"] for c in warm["candidates"]})
        cached = self._query(self.bj_query)
        self.assertTrue(cached["cache_hit"])

        self.pipe.ingest_weather_bulletins("wx-retraction", self._batch("wx-retraction"))
        stopped = self._query(self.bj_query)
        self.assertFalse(stopped["cache_hit"])
        self.assertEqual(stopped["blocked_cranes"].get("STC-100-BJ06"), [REASON_COVERAGE_GAP])
        self.assertNotIn("STC-100-BJ06", {c["crane_id"] for c in stopped["candidates"]})

        adj = self.pipe.adjudicate_weather_window(
            "BJ", self.bj_query["req_start_ts"], self.bj_query["req_end_ts"], crane_wind_limit=6
        )
        seg_states = [(tuple(s["window"]), s["state"]) for s in adj["segments"]]
        self.assertEqual(
            seg_states,
            [
                ((1765005000, 1765010000), SEGMENT_SUPPORTED),
                ((1765010000, 1765040000), SEGMENT_COVERAGE_GAP),
            ],
        )
        self.assertEqual(adj["segments"][0]["source_bulletin_id"], "WX-BJ-2001")


class TestWeatherScenarioAndHttp(_PipelineFixture):
    """End-to-end weather scenario, CLI shape, and HTTP routes."""

    def test_weather_scenario_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = CraneYardPipeline(state_dir=tmpdir)
            out = pipe.run_weather_scenario()
            steps = out["steps"]
            self.assertEqual(out["final_bulletin_version"], 8)

            initial_sh = steps["initial_dispatch"]["queries"][0]
            self.assertIn("XCA-1200-SH01", {c["crane_id"] for c in initial_sh["candidates"]})
            self.assertEqual(initial_sh["weather_version"], 1)

            self.assertEqual(steps["correction_blocks"]["queries"][0]["candidates"], [])
            restored = steps["correction_restores"]["queries"][0]
            self.assertIn("XCA-1200-SH01", {c["crane_id"] for c in restored["candidates"]})

            cross = steps["cross_forecast_adjudication"]
            self.assertEqual(
                [(tuple(s["window"]), s["source_bulletin_id"]) for s in cross["segments"]],
                [
                    ((1765005000, 1765032000), "WX-SH-1001"),
                    ((1765032000, 1765040000), "WX-SH-1003"),
                ],
            )

            late = steps["late_old_ignored"]["queries"][0]
            self.assertIn("XCA-1200-SH01", {c["crane_id"] for c in late["candidates"]})

            emergency = steps["emergency_survives_refresh"]["queries"][0]
            self.assertEqual(emergency["blocked_cranes"].get("XCA-1200-SH01"), ["TYPHOON_EMERGENCY_STOP"])
            cancelled = steps["emergency_cancelled_restores"]["queries"][0]
            self.assertIn("XCA-1200-SH01", {c["crane_id"] for c in cancelled["candidates"]})

            pre = steps["bj_dispatchable_before_retraction"]["queries"]
            self.assertTrue(pre[1]["cache_hit"])
            post = steps["retraction_gap_stops"]["queries"][0]
            self.assertEqual(post["blocked_cranes"].get("STC-100-BJ06"), [REASON_COVERAGE_GAP])

    def test_http_weather_routes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_server(host="127.0.0.1", port=0, state_dir=tmpdir)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                fleet = json.loads((SAMPLE_DIR / "crane_fleet_events.json").read_text(encoding="utf-8"))
                req_ingest = Request(
                    f"http://127.0.0.1:{port}/api/v1/cranes/ingest",
                    data=json.dumps({"batch_id": fleet["batch_id"], "events": fleet["events"]}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_ingest, timeout=5) as resp:
                    self.assertEqual(resp.status, 200)

                req_wx = Request(
                    f"http://127.0.0.1:{port}/api/v1/cranes/weather/bulletins",
                    data=json.dumps({"batch_id": "wx-http", "bulletins": self._batch("wx-routine-1")}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_wx, timeout=5) as resp:
                    wx_body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(wx_body["accepted_count"], 2)
                self.assertEqual(wx_body["bulletin_version"], 1)

                req_adj = Request(
                    f"http://127.0.0.1:{port}/api/v1/cranes/weather/adjudicate",
                    data=json.dumps(
                        {"city_code": "SH", "req_start_ts": 1765005000, "req_end_ts": 1765040000, "crane_wind_limit": 6}
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urlopen(req_adj, timeout=5) as resp:
                    adj_body = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(adj_body["enforced"])
                self.assertFalse(adj_body["blocked"])
                self.assertEqual(adj_body["bulletin_version"], 1)
            finally:
                server.shutdown()
                server.server_close()


if __name__ == "__main__":
    unittest.main()
