"""Review fixes M3-M9, L4, L7: settings load, streaming size cap, shared fetcher factory, fetched_at/after_id queries,
atomic counters, safe stop and pidfile."""
import gzip
import os
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import respx

from newsfeeder import cli, daemon, market as market_clock, sources as news_sources
from newsfeeder.clock import FakeClock
from newsfeeder.config import get_instance
from newsfeeder.crawler import Crawler, SourceConfig
from newsfeeder.errors import FeedError
from newsfeeder.fetch import MAX_BYTES
from newsfeeder.sources import HttpFetcher, Request
from newsfeeder.store import NewsStore
from test_api import Env

pytestmark = pytest.mark.unit
T0 = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)


class Counting:
    def __init__(self, store):
        self.store, self.keys = store, []

    def get_setting(self, key, default=None):
        self.keys.append(key)
        return self.store.get_setting(key, default)


# ---- M3 -----------------------------------------------------------------------------------------------------
def test_market_load_reads_each_stored_key_once(tmp_path):
    s = NewsStore(tmp_path / "n.db", FakeClock(T0))
    market_clock.set_clock(s, {"open": "09:00"}, actor="t", reason="t")
    c = Counting(s)
    market_clock.load(c)
    assert c.keys.count(market_clock.OPEN_KEY) == 1 and c.keys.count(market_clock.TZ_KEY) == 1
    s.close()


def test_crawler_caches_market_settings_briefly():
    clock, calls = FakeClock(T0), []
    m = market_clock.MarketSettings("UTC", "09:00", "17:00", 0, 600.0, ())
    cr = Crawler(None, None, clock, [], {}, market=lambda: calls.append(1) or m)
    cfgs = [SourceConfig(f"s{i}", "rss", {"url": "https://x.test/f"}, 10, True) for i in range(5)]
    for c in cfgs:
        cr.interval_for(c)
    assert len(calls) == 1
    clock.advance(seconds=Crawler.MARKET_CACHE_S + 1)
    cr.interval_for(cfgs[0])
    assert len(calls) == 2


# ---- M4 + L7 ------------------------------------------------------------------------------------------------
def fetcher(**kw):
    return HttpFetcher(["x.test"], client=httpx.Client(), sleep=lambda s: None, **kw)


@respx.mock
def test_body_is_streamed_and_aborted_at_the_cap():
    pulled = []

    def chunks():
        for _ in range(100):
            pulled.append(1)
            yield b"x" * 1_000_000

    respx.get("https://x.test/f").respond(200, content=chunks())
    with pytest.raises(FeedError, match="too large"):
        fetcher().fetch(Request("https://x.test/f"))
    assert len(pulled) < 100            # stopped long before the whole body


@respx.mock
def test_decompressed_size_is_capped():
    bomb = gzip.compress(b"a" * (MAX_BYTES + 1000))
    assert len(bomb) < 100_000
    respx.get("https://x.test/f").respond(200, content=bomb, headers={"Content-Encoding": "gzip"})
    with pytest.raises(FeedError, match="too large"):
        fetcher().fetch(Request("https://x.test/f"))


@respx.mock
def test_normal_body_still_decoded():
    respx.get("https://x.test/f").respond(200, text="héllo")
    assert fetcher().fetch(Request("https://x.test/f")).text == "héllo"


@respx.mock
@pytest.mark.parametrize("value", ["-5", "nan", "inf", "x"])
def test_retry_after_is_clamped(value):
    respx.get("https://x.test/f").mock(side_effect=[httpx.Response(429, headers={"Retry-After": value}), httpx.Response(200, text="ok")])
    sleeps = []
    f = HttpFetcher(["x.test"], client=httpx.Client(), sleep=sleeps.append)
    assert f.fetch(Request("https://x.test/f")).text == "ok"
    assert all(0 <= s <= 30 for s in sleeps)


# ---- M5 -----------------------------------------------------------------------------------------------------
def test_crawl_once_and_daemon_share_the_fetcher_factory(tmp_path, monkeypatch):
    seen = []
    real = news_sources.build_fetcher

    def spy(domains, contact=None, **kw):
        f = real(domains, contact, **kw)
        seen.append(f)
        return f

    monkeypatch.setattr(news_sources, "build_fetcher", spy)
    store = NewsStore(tmp_path / "n.db", FakeClock(T0))
    out = []
    cli._crawl(store, FakeClock(T0), None, out.append)         # no source enabled: returns before building
    from newsfeeder import settings
    store.set_setting(settings.SOURCES_KEY, [{"name": "a", "adapter": "rss", "params": {"url": "https://x.test/f"}, "interval_s": 60,
                                   "enabled": True}], actor="t", reason="t")
    monkeypatch.setattr(Crawler, "crawl_once", lambda self: {})
    cli._crawl(store, FakeClock(T0), None, out.append)
    assert seen and seen[0]._host_intervals[news_sources.SEC_HOST] == news_sources.SEC_MIN_INTERVAL
    assert daemon.SEC_HOST == news_sources.SEC_HOST
    store.close()


# ---- M6 -----------------------------------------------------------------------------------------------------
@pytest.fixture
def store(make_store, store_kind):
    return make_store(store_kind, FakeClock(T0))


def put(s, n, fetched):
    return s.add_item(source="s", url=f"https://x.com/{n}", title=f"t{n}", body="", published_at=T0 - timedelta(days=n),
                      published_tz="UTC", fetched_at=fetched)[0]


def test_fetched_filters_and_after_id_keyset(store):
    ids = [put(store, n, T0 + timedelta(hours=n)) for n in range(5)]
    r = store.query(fetched_since=T0 + timedelta(hours=2), fetched_until=T0 + timedelta(hours=3))
    assert sorted(i["id"] for i in r["items"]) == ids[2:4]
    seen, cursor = [], 0
    while cursor is not None:
        page = store.query(after_id=cursor, limit=2)
        seen += [i["id"] for i in page["items"]]
        cursor = page["next_after_id"]
    assert seen == ids                                  # oldest first, each exactly once
    assert store.query(after_id=ids[2])["items"][0]["id"] == ids[3]
    with pytest.raises(ValueError):
        store.query(after_id=1, before="2026-01-01T00:00:00.000000Z|1")


def test_existing_params_still_work(store):
    ids = [put(store, n, T0) for n in range(3)]
    assert [i["id"] for i in store.query()["items"]] == ids          # newest published first (n=0 newest)


def test_fetched_at_index_exists(tmp_path):
    s = NewsStore(tmp_path / "n.db", FakeClock(T0))
    names = {r[1] for r in s.db.execute("PRAGMA index_list(items)")}
    assert "items_fetched" in names
    s.close()


def test_api_params_and_validation(tmp_path):
    e = Env(tmp_path)
    for n in range(3):
        e.add(f"n{n}", n * 10)
    s, b = e.get("/v1/news?after_id=0&limit=2")
    assert s == 200 and len(b["items"]) == 2 and b["next_after_id"] == b["items"][-1]["id"]
    assert [i["id"] for i in b["items"]] == sorted(i["id"] for i in b["items"])
    s, b = e.get("/v1/news?fetched_since=2000-01-01T00:00:00Z&fetched_until=2100-01-01T00:00:00Z")
    assert s == 200 and len(b["items"]) == 3
    for q in ("after_id=-1", "after_id=abc", "after_id=%D9%A1", "after_id=1&before=a%7C1",
              "fetched_since=2026-01-01T00:00:00", "fetched_since=2026-02-01T00:00:00Z&fetched_until=2026-01-01T00:00:00Z"):
        assert e.get("/v1/news?" + q)[0] == 422, q
    assert e.get("/v1/news?limit=%D9%A1")[0] == 422          # non-ASCII digit
    assert e.get("/v1/news/%D9%A1")[0] in (404, 422)
    e.store.close()


def test_api_out_of_range_time_is_422_not_500(tmp_path):
    e = Env(tmp_path)
    assert e.get("/v1/news?since=0001-01-01T00:00:00%2B05:00")[0] == 422
    e.store.close()


def test_mcp_and_cli_expose_new_params(tmp_path, capsys):
    from newsfeeder import mcp_server
    import inspect
    src = inspect.getsource(mcp_server)
    assert "fetched_since" in src and "after_id" in src
    assert "--after-id" in inspect.getsource(cli)


# ---- M8 -----------------------------------------------------------------------------------------------------
def test_counter_increment_is_one_atomic_statement(store):
    with store._lock, store.db:
        store._bump("delivered", 3)
        store._bump("delivered")
        store._bump("fresh", 2)
    assert store._state("delivered") == 4 and store._state("fresh") == 2


def test_counter_concurrent_increments_lose_nothing(tmp_path):
    s = NewsStore(tmp_path / "n.db", FakeClock(T0))

    def work():
        for _ in range(50):
            with s._lock, s.db:
                s._bump("dropped")

    ts = [threading.Thread(target=work) for _ in range(4)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert s._state("dropped") == 200
    s.close()


# ---- M9 -----------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def test_stop_refuses_a_pid_that_is_not_newsfeeder(inst):
    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        inst.run_dir.mkdir(parents=True, exist_ok=True)
        inst.pidfile.write_text(str(p.pid))
        lines = []
        assert cli._stop(inst, lines.append) == 1
        assert p.poll() is None and "not a newsfeeder process" in lines[0]
    finally:
        p.kill()
        p.wait()


def test_stop_catches_permission_error(inst, monkeypatch):
    inst.run_dir.mkdir(parents=True, exist_ok=True)
    inst.pidfile.write_text(str(os.getpid()))
    monkeypatch.setattr(daemon, "is_newsfeeder_process", lambda pid: True)
    monkeypatch.setattr(os, "kill", lambda pid, sig: (_ for _ in ()).throw(PermissionError()) if sig == 15 else None)
    lines = []
    assert cli._stop(inst, lines.append) == 1 and "not allowed" in lines[0]


def test_is_newsfeeder_process_false_for_plain_python():
    assert daemon.is_newsfeeder_process(os.getpid()) is False or "newsfeeder" in open(f"/proc/{os.getpid()}/cmdline").read() \
        if os.path.exists("/proc") else True


def test_pidfile_is_created_exclusively_and_unlinks_only_its_own(inst, monkeypatch):
    inst.run_dir.mkdir(parents=True, exist_ok=True)
    flags = []
    real_open = os.open
    monkeypatch.setattr(os, "open", lambda p, f, *a: flags.append(f) or real_open(p, f, *a))

    def fake_run(instance, out, **kw):
        instance.pidfile.write_text("999999999")        # someone else took the file meanwhile
        return 0

    monkeypatch.setattr(daemon, "run", fake_run)
    assert daemon.run_with_pidfile(inst, lambda t: None) == 0
    assert any(f & os.O_EXCL for f in flags)
    assert inst.pidfile.read_text() == "999999999"        # not ours: left alone
    inst.pidfile.unlink()
    monkeypatch.setattr(daemon, "run", lambda *a, **k: 0)
    assert daemon.run_with_pidfile(inst, lambda t: None) == 0 and not inst.pidfile.exists()
