"""The daemon: starts on a free port with a fake fetcher, serves /v1/health, crawls only what the user enabled."""
import json
import socket
import threading
import time
import urllib.request

import pytest

from newsfeeder import daemon, settings
from newsfeeder.clock import SystemClock
from newsfeeder.config import get_instance
from newsfeeder.sources import HttpFetcher, Response
from newsfeeder.store import NewsStore

pytestmark = pytest.mark.unit
RSS = """<?xml version="1.0"?><rss version="2.0"><channel>
<item><title>Fed holds rates</title><link>https://www.federalreserve.gov/a</link><description>x</description>
<pubDate>Mon, 02 Nov 2026 15:00:00 GMT</pubDate></item></channel></rss>"""


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Fetcher:
    def __init__(self):
        self.calls = []

    def fetch(self, req, validators=None):
        self.calls.append(req.url)
        return Response(200, RSS, {})


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


class Running:
    def __init__(self, inst, fetcher):
        self.stop, self.ready, self.lines, self.code = threading.Event(), threading.Event(), [], None
        self.port = free_port()
        self.thread = threading.Thread(target=self._run, args=(inst, fetcher))

    def _run(self, inst, fetcher):
        self.code = daemon.run(inst, self.lines.append, port=self.port, fetcher=fetcher, stop=self.stop,
                               on_ready=lambda p: self.ready.set(), poll_s=0.05, handle_signals=False)

    def __enter__(self):
        self.thread.start()
        assert self.ready.wait(10)
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join(15)
        assert not self.thread.is_alive()

    def health(self):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/v1/health", timeout=5) as r:
            return r.status, json.loads(r.read())


def test_starts_serves_health_and_shuts_down(inst):
    with Running(inst, Fetcher()) as d:
        status, body = d.health()
        assert status == 200 and body["status"] == "ready" and body["provider"] == "feeds"
    assert d.code == 0
    assert any("newsfeeder stopped" in line for line in d.lines)
    assert (inst.auth_db.stat().st_mode & 0o777) == 0o600


def test_starts_on_a_fresh_home_with_no_other_database(inst):
    assert not inst.root.exists()
    with Running(inst, Fetcher()):
        pass
    assert inst.news_db.exists() and sorted(p.name for p in inst.root.iterdir() if p.suffix == ".db") == [
        "news.db", "newsfeeder-auth.db"]


def test_nothing_is_fetched_until_the_user_enables_a_source(inst):
    fetcher = Fetcher()
    with Running(inst, fetcher):
        time.sleep(0.4)
    assert fetcher.calls == []


def test_an_enabled_source_is_crawled_without_restart(inst):
    fetcher = Fetcher()
    with Running(inst, fetcher):
        other = NewsStore(inst.news_db, SystemClock())              # what the CLI does, from another connection
        other.set_setting(settings.SOURCES_KEY, [
            {"name": "fed", "adapter": "rss", "params": {"url": "https://www.federalreserve.gov/feed.xml"},
             "interval_s": 3600, "enabled": True}], actor="test", reason="t")
        other.close()
        deadline = time.time() + 10
        while not fetcher.calls and time.time() < deadline:
            time.sleep(0.05)
    assert fetcher.calls


def test_sec_requests_are_paced_at_ten_per_second(inst):
    store = NewsStore(inst.news_db, SystemClock())
    cfg = daemon.StoreSettings(store, lambda: "")
    f = cfg.fetcher()
    assert isinstance(f, HttpFetcher)
    assert f._host_intervals == {"www.sec.gov": 0.1}
    assert cfg.fetcher() is f                                         # unchanged settings keep the same fetcher
    store.set_setting(settings.DOMAINS_KEY, ["www.sec.gov"], actor="t", reason="t")
    assert cfg.fetcher() is not f                                     # a changed allow-list is picked up
    assert cfg.fetcher().allowed == {"www.sec.gov"}
    store.close()


def test_finnhub_key_is_a_callable_never_in_the_url(inst):
    inst.secrets_dir.mkdir(parents=True, exist_ok=True)
    (inst.secrets_dir / "finnhub.key").write_text("sekret\n")
    read = daemon.finnhub_key_reader(inst)
    assert read() == "sekret"
    store = NewsStore(inst.news_db, SystemClock())
    cfg = daemon.StoreSettings(store, read)
    store.set_setting(settings.SOURCES_KEY, [{"name": "finnhub", "adapter": "finnhub", "interval_s": 900,
                                              "enabled": True}], actor="t", reason="t")
    src = cfg.sources()[0]
    assert callable(src["params"]["api_key"])
    assert "sekret" not in json.dumps(src, default=lambda o: "<callable>")
    store.close()
    (inst.secrets_dir / "finnhub.key").unlink()
    assert read() == ""


def test_pidfile_guard_refuses_a_second_daemon(inst):
    import os
    inst.run_dir.mkdir(parents=True)
    import subprocess
    sleeper = subprocess.Popen(["sleep", "30"])
    try:
        inst.pidfile.write_text(str(sleeper.pid))
        lines = []
        assert daemon.run_with_pidfile(inst, lines.append, handle_signals=False) == 1
        assert "already runs" in lines[0]
        sleeper.kill(); sleeper.wait()
        assert daemon.read_pid(inst) is None and not inst.pidfile.exists()      # a stale pidfile is removed
    finally:
        sleeper.kill()
    assert os.getpid() != sleeper.pid
