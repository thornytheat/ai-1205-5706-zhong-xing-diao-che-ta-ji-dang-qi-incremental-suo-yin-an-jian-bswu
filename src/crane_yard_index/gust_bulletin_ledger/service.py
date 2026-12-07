"""Public service facade for the weather bulletin ledger and wind adjudication gate."""

from __future__ import annotations

from typing import Any, Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow

from .bulletin_resolver import adjudicate_lift_window, parse_bulletin, resolve_city_snapshot
from .contracts import (
    BulletinIngestResult,
    BulletinRejection,
    CityForecastSnapshot,
    LiftWindAdjudication,
    WeatherBulletin,
)


class WeatherBulletinService:
    """Ledger of weather station bulletins with a monotonic safety-inspection version.

    The ``bulletin_version`` increments on every accepted mutation and is bound
    into downstream query caches, so results computed before a rule update can
    never be reused for dispatch afterwards.
    """

    def __init__(self, default_wind_limit: int = 6) -> None:
        self._default_wind_limit = default_wind_limit
        self._bulletins: dict[str, WeatherBulletin] = {}
        self._version: int = 0
        self._snapshots: dict[str, CityForecastSnapshot] = {}

    @property
    def bulletin_version(self) -> int:
        """Monotonic safety-inspection version of the bulletin ledger."""
        return self._version

    @property
    def default_wind_limit(self) -> int:
        return self._default_wind_limit

    def ingest_bulletins(
        self,
        raw_bulletins: Iterable[dict[str, Any]],
        batch_id: str = "wx-batch",
    ) -> BulletinIngestResult:
        """Accept forecast/correction/retraction/emergency bulletins order-independently."""
        accepted: list[WeatherBulletin] = []
        rejected: list[BulletinRejection] = []
        for raw in raw_bulletins:
            bulletin, err = parse_bulletin(raw)
            if err is not None:
                rejected.append(err)
                continue
            assert bulletin is not None
            if bulletin.bulletin_id in self._bulletins:
                rejected.append(
                    BulletinRejection(bulletin.bulletin_id, "DUPLICATE_BULLETIN_ID", "bulletin_id already ingested")
                )
                continue
            self._bulletins[bulletin.bulletin_id] = bulletin
            accepted.append(bulletin)

        if accepted:
            self._version += 1
            self._snapshots.clear()

        cities = tuple(sorted({b.city_code for b in accepted}))
        dangling = self._collect_dangling_references(cities)
        return BulletinIngestResult(
            batch_id=batch_id,
            accepted_count=len(accepted),
            rejected_count=len(rejected),
            rejected=tuple(rejected),
            dangling_references=dangling,
            bulletin_version=self._version,
            city_codes=cities,
        )

    def _collect_dangling_references(self, city_codes: tuple[str, ...]) -> tuple[str, ...]:
        dangling: set[str] = set()
        for city in city_codes:
            dangling.update(self.snapshot_for_city(city).dangling_references)
        return tuple(sorted(dangling))

    def snapshot_for_city(self, city_code: str) -> CityForecastSnapshot:
        """Return the resolved forecast snapshot for a city at the current version."""
        city = city_code.strip().upper()
        snap = self._snapshots.get(city)
        if snap is None:
            city_bulletins = [b for b in self._bulletins.values() if b.city_code == city]
            snap = resolve_city_snapshot(city, city_bulletins, self._version)
            self._snapshots[city] = snap
        return snap

    def adjudicate_lift(
        self,
        city_code: str,
        req_window: ScheduleWindow,
        crane_wind_limit: int | None = None,
    ) -> LiftWindAdjudication:
        """Rule which sub-windows of [req_start, req_end) the current forecasts support."""
        snapshot = self.snapshot_for_city(city_code)
        return adjudicate_lift_window(snapshot, req_window, crane_wind_limit, self._default_wind_limit)

    def list_bulletins(self, city_code: str | None = None) -> list[WeatherBulletin]:
        """List ledger bulletins, optionally filtered by city, in deterministic order."""
        items = sorted(self._bulletins.values(), key=lambda b: (b.issued_seq, b.bulletin_id))
        if city_code is not None:
            city = city_code.strip().upper()
            items = [b for b in items if b.city_code == city]
        return items
