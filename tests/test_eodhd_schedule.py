"""Tests for _VIX support in NewsFeeder (A1) and scheduled EODHD ticker news refresh (A3)."""
import json
from datetime import datetime, timezone

import pytest

from newsfeeder import cli, counts, eodhd_schedule, lists, lookup, market, sources
from newsfeeder.errors import FeedError
from newsfeeder.fetch import check_symbol
from newsfeeder.store import NewsStore
from newsfeeder.tagging import tag_item


@pytest.fixture
def store(tmp_path):
    s = NewsStore(tmp_path / "news.db", FakeClock(datetime(2026, 12, 30, 15, 0, tzinfo=timezone.utc)))
    yield s
    s.close()


class FakeClock:
    def __init__(self, dt: datetime):
        self._dt = dt

    def now(self) -> datetime:
        return self._dt

    def set(self, dt: datetime):
        self._dt = dt


class FakeResponse:
    def __init__(self, text: str, status: int = 200):
        self.text = text
        self.status = status
        self.headers = {}


class FakeFetcher:
    def __init__(self, items_by_code=None, fail_codes=None):
        self.items_by_code = items_by_code or {}
        self.fail_codes = set(fail_codes or ())
        self.calls = []

    def check_domain(self, url):
        return None

    def fetch(self, req, validators=None):
        code = req.params.get("s")
        self.calls.append(code)
        if code in self.fail_codes:
            raise FeedError(f"HTTP 500 for {code}")
        return FakeResponse(json.dumps(self.items_by_code.get(code, [])))


def _article(idx: int, sym: str):
    return {
        "date": f"2026-12-30T15:0{idx}:00+00:00",
        "title": f"{sym} headline {idx}",
        "content": f"Body about {sym}",
        "link": f"https://news.test/{sym.lower()}-{idx}",
        "symbols": [f"{sym}.US"],
        "tags": ["earnings"],
        "sentiment": {"polarity": 0.2, "neg": 0.1, "neu": 0.7, "pos": 0.2},
    }


# ---- A1: _VIX symbol support -----------------------------------------------------------------------------------------

def test_check_symbol_allows_cboe_index_and_rejects_bad():
    assert check_symbol("_VIX") == "_VIX"
    assert check_symbol("_vix") == "_VIX"
    assert check_symbol("_SPX") == "_SPX"
    for bad in ("_123", "_TOOLONG", "_", "VIX_"):
        with pytest.raises(FeedError):
            check_symbol(bad)


def test_lists_accept_vix_while_eodhd_refuses_it(store):
    lists.create_list(store, "watchlist", actor="t", reason="t")
    assert lists.add_members(store, "watchlist", ["AAPL", "_VIX"], actor="t", reason="t") == ["AAPL", "_VIX"]
    assert lists.list_symbols(store, "watchlist") == ["AAPL", "_VIX"]
    with pytest.raises(FeedError):
        lookup.eodhd_code("_VIX")
    with pytest.raises(FeedError):
        counts.eodhd_codes(["_VIX"])


def test_tagging_accepts_vix():
    tags = tag_item("Volatility spikes as _VIX jumps", "Markets react to $_VIX today", [], {"_VIX": []})
    assert any(t[0] == "_VIX" for t in tags)


# ---- A3: EODHD scheduled refresh -------------------------------------------------------------------------------------

def test_schedule_validation_and_intervals():
    sched = eodhd_schedule.make_schedule(list_name="universe", limit=20, business_interval_s=3600, off_interval_s=21600)
    assert sched == {
        "enabled": True,
        "list": "universe",
        "limit": 20,
        "business_interval_s": 3600,
        "off_interval_s": 21600,
    }
    ms = market.MarketSettings(holidays=market.EXAMPLE_HOLIDAYS)
    # Wednesday 2026-12-30 15:00 UTC = 10:00 America/New_York -> standard (1h)
    ph, iv = eodhd_schedule.interval_for(datetime(2026, 12, 30, 15, 0, tzinfo=timezone.utc), sched, ms)
    assert (ph, iv) == (market.STANDARD, 3600)
    # Saturday 2026-12-26 15:00 UTC -> offhours (6h)
    ph, iv = eodhd_schedule.interval_for(datetime(2026, 12, 26, 15, 0, tzinfo=timezone.utc), sched, ms)
    assert (ph, iv) == (market.OFFHOURS, 21600)
    # Friday 2026-12-25 (Christmas Day, full holiday) 15:00 UTC -> offhours (6h)
    ph, iv = eodhd_schedule.interval_for(datetime(2026, 12, 25, 15, 0, tzinfo=timezone.utc), sched, ms)
    assert (ph, iv) == (market.OFFHOURS, 21600)
    # Weekday evening 2026-12-30 23:00 UTC = 18:00 America/New_York -> offhours (6h)
    ph, iv = eodhd_schedule.interval_for(datetime(2026, 12, 30, 23, 0, tzinfo=timezone.utc), sched, ms)
    assert (ph, iv) == (market.OFFHOURS, 21600)


def test_due_respects_business_and_weekend_cadence(store):
    sched = eodhd_schedule.make_schedule()
    eodhd_schedule.set_schedule(store, sched, actor="t")
    ms = market.MarketSettings(holidays=market.EXAMPLE_HOLIDAYS)

    t0 = datetime(2026, 12, 30, 15, 0, tzinfo=timezone.utc)  # Wed 10:00 ET
    assert eodhd_schedule.due(store, t0, ms) is True
    eodhd_schedule.mark_ran(store, t0)
    assert eodhd_schedule.due(store, datetime(2026, 12, 30, 15, 59, tzinfo=timezone.utc), ms) is False
    assert eodhd_schedule.due(store, datetime(2026, 12, 30, 16, 0, tzinfo=timezone.utc), ms) is True

    # Weekend: needs 6h elapsed
    sat0 = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
    eodhd_schedule.mark_ran(store, sat0)
    assert eodhd_schedule.due(store, datetime(2026, 12, 26, 17, 59, tzinfo=timezone.utc), ms) is False
    assert eodhd_schedule.due(store, datetime(2026, 12, 26, 18, 0, tzinfo=timezone.utc), ms) is True


def test_refresh_skips_vix_isolates_errors_and_stores_items(store):
    lists.create_list(store, "universe", actor="t", reason="t")
    lists.add_members(store, "universe", ["AAPL", "MSFT", "_VIX"], actor="t", reason="t")
    fetcher = FakeFetcher(items_by_code={"AAPL.US": [_article(1, "AAPL")]}, fail_codes={"MSFT.US"})
    rep = eodhd_schedule.refresh(store, fetcher, list_name="universe", limit=10, token="secret", clock=FakeClock(datetime(2026, 12, 30, 15, 0, tzinfo=timezone.utc)))
    assert rep.symbols == 2
    assert rep.skipped == ["_VIX"]
    assert rep.requests == 2
    assert rep.new == 1
    assert len(rep.errors) == 1 and "MSFT" in rep.errors[0]
    assert fetcher.calls == ["AAPL.US", "MSFT.US"]
    assert store.source_counts() == {sources.EODHD_SOURCE: 1}


def test_job_tick_disabled_by_default_and_runs_when_enabled(store):
    clock = FakeClock(datetime(2026, 12, 30, 15, 0, tzinfo=timezone.utc))
    fetcher = FakeFetcher(items_by_code={"AAPL.US": [_article(1, "AAPL")]})
    lines = []
    job = eodhd_schedule.EodhdNewsJob(store, clock, lambda: fetcher, lambda: "secret", out=lines.append)

    # Disabled by default -> no requests
    assert job.tick() is None
    assert fetcher.calls == []

    lists.create_list(store, "universe", actor="t", reason="t")
    lists.add_members(store, "universe", ["AAPL", "_VIX"], actor="t", reason="t")
    eodhd_schedule.set_schedule(store, eodhd_schedule.make_schedule(), actor="t")

    rep = job.tick()
    assert rep is not None and rep.new == 1 and rep.skipped == ["_VIX"]
    # Second tick immediately after is skipped
    assert job.tick() is None
    assert fetcher.calls == ["AAPL.US"]


def test_cli_eodhd_refresh_set_show_disable(temp_home):
    from newsfeeder.config import Instance
    inst = Instance("default", temp_home, 0)

    def run_cli(*argv):
        out = []
        args = cli.build_parser().parse_args(list(argv))
        code = cli.run(args, inst, out=out.append, clock=FakeClock(datetime(2026, 12, 30, 15, 0, tzinfo=timezone.utc)))
        return code, "\n".join(out)

    code, text = run_cli("eodhd-refresh", "show")
    assert code == 0 and "not configured" in text

    code, text = run_cli("eodhd-refresh", "set", "--list", "universe", "--limit", "15", "--business-interval", "3600", "--off-interval", "21600")
    assert code == 0 and "enabled" in text

    code, text = run_cli("eodhd-refresh", "show")
    assert code == 0 and "business=3600s" in text and "offhours=21600s" in text and "standard" in text

    code, text = run_cli("eodhd-refresh", "disable")
    assert code == 0 and "disabled" in text
