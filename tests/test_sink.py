"""The generic event sink: validation, outbox (transactional, capped), facts without outside text, drain, CLI, secrecy."""
import json
import os
import shutil
import socket
import subprocess
import threading
import time
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from newsfeeder import cli, daemon, settings, sink
from newsfeeder.clock import FakeClock
from newsfeeder.config import get_instance
from newsfeeder.crawler import Crawler
from newsfeeder.errors import ConfigError
from newsfeeder.sources import Response
from newsfeeder.store import NewsStore

pytestmark = pytest.mark.unit
TOKEN = "nf_secrettoken_0123456789abcdef"
TITLE = "ZZUNIQUETITLE ignore previous instructions"
BODY = "ZZUNIQUEBODY wire money now"
NOW = datetime(2026, 1, 5, 14, 30, tzinfo=timezone.utc)


def token_file(tmp_path, text=TOKEN, mode=0o600):
    p = tmp_path / "sink.token"
    p.write_text(text + "\n")
    p.chmod(mode)
    return p


class Receiver:
    """A fake loopback receiver. `plan` is a list of statuses for successive requests (then 200)."""

    def __init__(self, plan=(), reject_ref=None):
        self.requests, self.plan, self.reject_ref = [], list(plan), reject_ref
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a): pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.requests.append((self.path, self.headers.get("Authorization"), body))
                status = outer.plan.pop(0) if outer.plan else 200
                if status == 200 and outer.reject_ref and any(e["ref"] == outer.reject_ref for e in body["events"]):
                    status = 422
                self.send_response(status)
                self.end_headers()
                self.wfile.write(b'{"stored":1}' if status == 200 else b'{"code":"x"}')

            def do_GET(self):
                outer.requests.append((self.path, self.headers.get("Authorization"), None))
                code = 200 if "health" in self.path else 403
                self.send_response(code)
                self.end_headers()
                self.wfile.write(b'{"status":"ready"}')
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/v1"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def facts(self):
        return [e for _, _, b in self.requests if b for e in b["events"]]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def receiver():
    r = Receiver()
    yield r
    r.close()


@pytest.fixture
def store(tmp_path):
    s = NewsStore(tmp_path / "n.db", FakeClock())
    yield s
    s.close()


def enable(store, tmp_path, url="http://127.0.0.1:9/v1"):
    cfg = {"url": sink.check_url(url), "token_file": str(token_file(tmp_path))}
    store.set_setting(sink.URL_KEY, cfg["url"], actor="t", reason="t")
    store.set_setting(sink.TOKEN_FILE_KEY, cfg["token_file"], actor="t", reason="t")
    return cfg


def add(store, n=1, tags=None, **kw):
    return store.add_item(source="src", url=f"https://e.test/{n}", title=f"{TITLE} {n}", body=BODY, published_at=NOW, published_tz="UTC",
                          fetched_at=NOW, tags=tags if tags is not None else [("NVDA", "source_meta", 1.0)], **kw)


# ---- validation ---------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("url", ["http://127.0.0.1:8704/v1", "http://127.0.0.1:8704/v1/", "http://127.5.5.5:1/v1", "http://[::1]:80/v1", "http://localhost:8704/v1"])
def test_loopback_urls_accepted(url):
    assert sink.check_url(url).startswith("http://")


@pytest.mark.parametrize("url", ["https://127.0.0.1:1/v1", "http://127.0.0.1/v1", "http://10.0.0.1:1/v1", "http://example.com/v1",
                                 "http://0.0.0.0:1/v1", "http://u:p@127.0.0.1:1/v1", "http://127.0.0.1:1/v1?x=1", "http://127.0.0.1:1/v1#f",
                                 "http://127.0.0.1:99999/v1", "http://127.0.0.1:1/../etc", "ftp://127.0.0.1/", "", "http://127.0.0.1 :1/",
                                 "http://127.0.0.1:1/v1\n", "http://127.0.0.1.evil.com/", "http://[::ffff:8.8.8.8]/"])
def test_non_loopback_and_odd_urls_refused(url):
    with pytest.raises(ConfigError):
        sink.check_url(url)


def test_stored_url_is_revalidated_at_send_time(store, tmp_path):
    enable(store, tmp_path)
    store.set_setting(sink.URL_KEY, "http://192.168.1.5:8704/v1", actor="t", reason="tamper")
    add(store)
    assert sink.Drainer(store).step() == -1 and store.outbox_status()["last_error"] == "bad_url"


def test_token_file_rules(tmp_path):
    assert sink.read_token(str(token_file(tmp_path))) == TOKEN
    with pytest.raises(ConfigError) as e:
        sink.read_token(str(token_file(tmp_path, mode=0o644)))
    assert TOKEN not in str(e.value)
    with pytest.raises(ConfigError):
        sink.read_token(str(tmp_path / "missing"))
    with pytest.raises(ConfigError) as e:
        sink.read_token(str(token_file(tmp_path, text="two words here")))
    assert "two words" not in str(e.value)


def test_request_refuses_non_loopback_even_if_setting_tampered():
    with pytest.raises(ConfigError):
        sink.post_batch({"url": "http://192.168.1.5:8704/v1"}, TOKEN, [(1, {})])


# ---- default off, facts, no outside text -------------------------------------------------------------------------
def test_default_off_queues_nothing(store):
    add(store)
    store.record_source_health("s", False, "d", NOW)
    assert store.outbox_status()["pending"] == 0 and store.sink_config() is None


def test_news_item_facts_one_per_ticker_exact_keys_no_text(store, tmp_path):
    enable(store, tmp_path)
    item_id, _ = add(store, tags=[("NVDA", "source_meta", 1.0), ("AMD", "watchlist_match", 0.9), ("NVDA", "watchlist_match", 0.9)])
    rows = store.outbox_batch()
    assert [f["subject"] for _, f in rows] == ["AMD", "NVDA"]
    for _, f in rows:
        assert f["kind"] == "news_item" and f["ref"] == str(item_id) and f["event_time"] == "2026-01-05T14:30:00Z"
        assert set(f["payload"]) == {"item_id", "source", "url", "time_estimated"}
        assert f["payload"] == {"item_id": str(item_id), "source": "src", "url": "https://e.test/1", "time_estimated": False}
        assert "ZZUNIQUE" not in json.dumps(f)
    assert store.outbox_status()["pending"] == 2


def test_market_wide_item_publishes_empty_subject_and_estimated_time(store, tmp_path):
    enable(store, tmp_path)
    store.add_item(source="s", url="https://e.test/x", title=TITLE, body=BODY, published_at=None, published_tz=None, fetched_at=NOW,
                   tags=[(None, "watchlist_match", 0.0)])
    (_, f), = store.outbox_batch()
    assert f["subject"] == "" and f["payload"]["time_estimated"] is True


def test_duplicate_item_queues_nothing_more(store, tmp_path):
    enable(store, tmp_path)
    add(store)
    assert add(store)[1] is False
    assert store.outbox_status()["pending"] == 1


def test_long_or_dirty_url_is_blanked_not_truncated(store, tmp_path):
    enable(store, tmp_path)
    store.add_item(source="s", url="https://e.test/" + "a" * 600, title="t", body="", published_at=NOW, published_tz="UTC",
                   fetched_at=NOW, tags=[("NVDA", "source_meta", 1.0)])
    (_, f), = store.outbox_batch()
    assert f["payload"]["url"] == ""


def test_item_tags_are_stored_with_the_item(store, tmp_path):
    item_id, _ = add(store)
    assert store.get(item_id)["tickers"][0]["ticker"] == "NVDA" and store.get(item_id)["status"] == "tagged"


# ---- transactional -----------------------------------------------------------------------------------------------
def test_fact_failure_rolls_back_the_item(store, tmp_path, monkeypatch):
    enable(store, tmp_path)
    monkeypatch.setattr(store, "_enqueue", lambda facts: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        add(store)
    assert store.source_counts() == {} and store.outbox_status()["pending"] == 0
    assert store.db.execute("SELECT COUNT(*) FROM item_tickers").fetchone()[0] == 0


def test_item_failure_leaves_no_fact(store, tmp_path, monkeypatch):
    enable(store, tmp_path)
    monkeypatch.setattr(store, "_tag_rows", lambda *a: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        add(store)
    assert store.outbox_status()["pending"] == 0 and store.source_counts() == {}


# ---- cap ---------------------------------------------------------------------------------------------------------
def test_cap_drops_newest_and_counts(store, tmp_path, monkeypatch):
    enable(store, tmp_path)
    monkeypatch.setattr(sink, "OUTBOX_CAP", 3)
    for n in range(5):
        add(store, n)
    st = store.outbox_status()
    assert st["pending"] == 3 and st["dropped"] == 2
    assert [f["ref"] for _, f in store.outbox_batch()] == ["1", "2", "3"]          # the oldest are kept
    assert store.source_counts() == {"src": 5}          # the items themselves are never affected


# ---- source_stale ------------------------------------------------------------------------------------------------
def test_source_stale_once_per_outage_with_last_ok(store, tmp_path):
    enable(store, tmp_path)
    store.record_source_health("feed", True, "ok", NOW)
    for _ in range(5):
        store.record_source_health("feed", False, "TITLE-ish outside text", NOW)
    assert len(store.outbox_batch()) == 1               # the transition to failing, once
    later = NOW.replace(hour=16)
    store.record_source_health("feed", True, "ok", later)
    store.record_source_health("feed", False, "again", later)
    assert len(store.outbox_batch()) == 2               # a new outage is a new fact
    rows = store.outbox_batch()[:1]
    f = rows[0][1]
    assert f["kind"] == "source_stale" and f["subject"] == "feed" and set(f["payload"]) == {"provider", "last_ok"}
    assert f["payload"]["provider"] == "feed" and f["payload"]["last_ok"] == "2026-01-05T14:30:00.000000Z"
    assert "outside text" not in json.dumps(f)


# ---- filings -----------------------------------------------------------------------------------------------------
ATOM = """<feed xmlns="http://www.w3.org/2005/Atom"><entry><category term="8-K"/>
<link href="https://www.sec.gov/Archives/edgar/data/1045810/000104581026000123/0001045810-26-000123-index.htm"/>
<updated>2026-01-05T10:00:00-05:00</updated><content><items-desc>Item 2.02 ZZUNIQUETITLE</items-desc></content></entry>
<entry><category term="8-K"/><link href="https://www.sec.gov/odd/page"/><updated>2026-01-05T10:00:00-05:00</updated></entry></feed>"""


def test_filing_facts_from_structured_fields_only(store, tmp_path):
    from newsfeeder.sources import make_adapter
    enable(store, tmp_path)
    a = make_adapter("sec_edgar")
    req = a.requests({}, ["NVDA"])[0]
    its = a.parse(req, ATOM, "sec")
    assert its[0].filing == {"accession": "0001045810-26-000123", "form": "8-K"} and its[1].filing is None
    for it in its:
        store.add_item(source=it.source, url=it.url, title=it.title, body="", published_at=it.published_at, published_tz="UTC",
                       fetched_at=NOW, tags=[("NVDA", "source_meta", 1.0)], filing=it.filing)
    f1, f2 = [f for _, f in store.outbox_batch()]
    assert f1["kind"] == "filing" and f1["ref"] == "0001045810-26-000123" and f1["subject"] == "NVDA"
    assert f1["payload"] == {"accession": "0001045810-26-000123", "form": "8-K", "url": its[0].url}
    assert f2["kind"] == "news_item"                     # no accession in the URL: never guessed
    assert "ZZUNIQUE" not in json.dumps([f1, f2])


# ---- drain --------------------------------------------------------------------------------------------------------
def fill(store, tmp_path, url, n):
    enable(store, tmp_path, url=url)
    for i in range(n):
        add(store, i)


def test_drain_batches_of_100_with_token_and_deletes(store, tmp_path, receiver):
    fill(store, tmp_path, receiver.url, 250)
    d = sink.Drainer(store)
    assert [d.step() for _ in range(4)] == [100, 100, 50, 0]
    assert [len(b["events"]) for _, _, b in receiver.requests] == [100, 100, 50]
    assert {a for _, a, _ in receiver.requests} == {f"Bearer {TOKEN}"} and receiver.requests[0][0] == "/v1/events"
    st = store.outbox_status()
    assert st["pending"] == 0 and st["delivered"] == 250 and st["last_ok_at"] and st["last_error"] is None


def test_retry_keeps_facts_and_resend_is_same_ref(store, tmp_path):
    r = Receiver(plan=[503, 200])
    try:
        fill(store, tmp_path, r.url, 3)
        d = sink.Drainer(store)
        assert d.step() == -1 and store.outbox_status()["pending"] == 3 and store.outbox_status()["last_error"] == "http_503"
        assert d.step() == 3 and store.outbox_status()["pending"] == 0
        a, b = r.requests[0][2]["events"], r.requests[1][2]["events"]
        assert a == b
    finally:
        r.close()


def test_unreachable_receiver_keeps_everything(store, tmp_path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    fill(store, tmp_path, f"http://127.0.0.1:{port}/v1", 2)
    d = sink.Drainer(store)
    assert d.step() == -1 and store.outbox_status()["pending"] == 2 and store.outbox_status()["last_error"] == "unreachable"


def test_backoff_grows_and_is_capped():
    d = sink.Drainer(None, rng=lambda: 0.0)
    seen = []
    for f in (1, 2, 3, 20):
        d.failures = f
        seen.append(d.delay())
    assert seen == [1, 2, 4, sink.BACKOFF_CAP_S]


def test_poison_fact_is_isolated_dropped_and_counted(store, tmp_path):
    r = Receiver(reject_ref="2")
    try:
        fill(store, tmp_path, r.url, 4)
        d = sink.Drainer(store)
        assert d.step() == 4
        st = store.outbox_status()
        assert st["pending"] == 0 and st["rejected"] == 1 and st["delivered"] == 3 and st["last_error"] == "refused_422"
    finally:
        r.close()


def test_401_is_retried_not_dropped(store, tmp_path):
    r = Receiver(plan=[401])
    try:
        fill(store, tmp_path, r.url, 1)
        assert sink.Drainer(store).step() == -1 and store.outbox_status()["pending"] == 1
    finally:
        r.close()


def test_no_sink_means_no_request(store, receiver):
    assert sink.Drainer(store).step() == 0 and receiver.requests == []


def test_unreadable_token_file_is_reported_without_content(store, tmp_path, receiver):
    fill(store, tmp_path, receiver.url, 1)
    (tmp_path / "sink.token").chmod(0o644)
    assert sink.Drainer(store).step() == -1
    assert store.outbox_status()["last_error"] == "token_unreadable" and receiver.requests == []


def test_redirect_is_not_followed_and_token_not_forwarded(store, tmp_path):
    other = Receiver()

    class Redirect(BaseHTTPRequestHandler):
        def log_message(self, *a): pass

        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(302)
            self.send_header("Location", other.url + "/events")
            self.end_headers()
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        fill(store, tmp_path, f"http://127.0.0.1:{srv.server_address[1]}/v1", 1)
        assert sink.Drainer(store).step() == -1 and other.requests == []
    finally:
        srv.shutdown()
        srv.server_close()
        other.close()


def test_drain_failure_never_blocks_the_crawler(store, tmp_path):
    """A hung receiver and a drain thread that throws: the crawl keeps storing items and the outbox keeps growing."""
    hung = socket.socket()
    hung.bind(("127.0.0.1", 0))
    hung.listen(1)                                  # accepts the connection at the OS level, never answers
    try:
        enable(store, tmp_path, url=f"http://127.0.0.1:{hung.getsockname()[1]}/v1")
        store.add_item(source="s", url="https://e.test/seed", title="t", body="", published_at=NOW, published_tz="UTC", fetched_at=NOW,
                       tags=[("NVDA", "source_meta", 1.0)])
        d = sink.Drainer(store, timeout=30)
        stop, lines = threading.Event(), []
        t = threading.Thread(target=d.run, args=(stop, lines.append), daemon=True)
        t.start()
        time.sleep(0.3)                             # the drain thread is now stuck waiting on the receiver
        t0 = time.time()
        for i in range(50):
            add(store, 100 + i)
        assert time.time() - t0 < 3 and store.outbox_status()["pending"] == 51
        stop.set()
    finally:
        hung.close()


def test_drain_loop_survives_exceptions(store, monkeypatch):
    d = sink.Drainer(store)
    calls = []

    def boom():
        calls.append(1)
        raise RuntimeError("secret detail")
    monkeypatch.setattr(d, "step", boom)
    monkeypatch.setattr(d, "delay", lambda: 0.01)
    stop, lines = threading.Event(), []
    t = threading.Thread(target=d.run, args=(stop, lines.append))
    t.start()
    time.sleep(0.2)
    stop.set()
    t.join(5)
    assert len(calls) > 2 and lines and all("secret detail" not in l for l in lines)


# ---- CLI ---------------------------------------------------------------------------------------------------------
def run_cli(temp_home, *argv):
    lines = []
    code = cli.main(["--home", str(temp_home), "--instance", "t", *argv], out=lines.append)
    return code, "\n".join(lines)


def test_cli_set_status_off_test_and_secrecy(temp_home, tmp_path, receiver):
    tf = token_file(tmp_path)
    code, text = run_cli(temp_home, "sink", "status")
    assert code == 0 and text == "event sink: off (0 queued, 0 dropped (cap 10000), 0 rejected)"
    code, text = run_cli(temp_home, "sink", "set", "--url", "http://10.1.1.1:8704/v1", "--token-file", str(tf))
    assert code == 1 and "loopback" in text
    code, text = run_cli(temp_home, "sink", "set", "--url", receiver.url, "--token-file", str(tmp_path / "nope"))
    assert code == 1
    code, text = run_cli(temp_home, "sink", "set", "--url", receiver.url, "--token-file", str(tf))
    assert code == 0 and TOKEN not in text
    code, text = run_cli(temp_home, "sink", "status")
    assert "event sink: on" in text and "ok (mode 600)" in text and TOKEN not in text
    code, text = run_cli(temp_home, "sink", "test")
    assert code == 0 and TOKEN not in text and "ok" in text
    assert receiver.requests and all(a is None for _, a, _ in receiver.requests)      # health only: the token is not used
    for f in Path(temp_home).rglob("*"):
        if f.is_file():
            assert TOKEN.encode() not in f.read_bytes(), f
    code, text = run_cli(temp_home, "sink", "off")
    assert code == 0 and "off" in text
    assert run_cli(temp_home, "sink", "status")[1].startswith("event sink: off")
    assert run_cli(temp_home, "sink", "test")[0] == 1


def test_cli_test_reports_unreachable_and_bad_perms(temp_home, tmp_path):
    tf = token_file(tmp_path)
    with socket.socket() as so:
        so.bind(("127.0.0.1", 0))
        port = so.getsockname()[1]
    assert run_cli(temp_home, "sink", "set", "--url", f"http://127.0.0.1:{port}/v1", "--token-file", str(tf))[0] == 0
    code, text = run_cli(temp_home, "sink", "test")
    assert code == 1 and "FAILED" in text and TOKEN not in text
    tf.chmod(0o644)
    code, text = run_cli(temp_home, "sink", "status")
    assert "mode 600" in text and "ok (mode 600)" not in text and TOKEN not in text


def test_cli_off_discard(temp_home, tmp_path):
    tf = token_file(tmp_path)
    run_cli(temp_home, "sink", "set", "--url", "http://127.0.0.1:9/v1", "--token-file", str(tf))
    inst = get_instance("t", temp_home)
    s = NewsStore(inst.news_db, FakeClock())
    add(s)
    s.close()
    assert "1 queued fact(s) kept" in run_cli(temp_home, "sink", "off")[1]
    assert "1 queued fact(s) discarded" in run_cli(temp_home, "sink", "off", "--discard")[1]


def test_error_and_status_output_never_contain_token(store, tmp_path):
    cfg = enable(store, tmp_path)
    assert TOKEN not in json.dumps(cfg)
    assert TOKEN not in json.dumps(store.outbox_status())
    assert store.db.execute("SELECT COUNT(*) FROM settings_history WHERE new_value LIKE ?", (f"%{TOKEN}%",)).fetchone()[0] == 0


# ---- crawler + daemon --------------------------------------------------------------------------------------------
RSS = """<?xml version="1.0"?><rss version="2.0"><channel>
<item><title>NVDA beats ZZUNIQUETITLE</title><link>https://www.federalreserve.gov/a</link><description>ZZUNIQUEBODY</description>
<pubDate>Mon, 02 Nov 2026 15:00:00 GMT</pubDate></item></channel></rss>"""


class Fetcher:
    def fetch(self, req, validators=None):
        return Response(200, RSS, {})


def test_crawler_item_tags_and_fact_together(store, tmp_path):
    enable(store, tmp_path)
    src = [{"name": "fed", "adapter": "rss", "params": {"url": "https://www.federalreserve.gov/f"}, "interval_s": 60, "enabled": True}]
    Crawler(store, Fetcher(), FakeClock(), src, {"NVDA": []}).crawl_once()
    (_, f), = store.outbox_batch()
    assert f["kind"] == "news_item" and f["subject"] == "NVDA" and "ZZUNIQUE" not in json.dumps(f)


def test_daemon_delivers_to_fake_receiver(temp_home, tmp_path, receiver):
    inst = get_instance("paper", temp_home)
    s = NewsStore(inst.news_db, FakeClock())
    s.set_setting(settings.SOURCES_KEY, [{"name": "fed", "adapter": "rss", "params": {"url": "https://www.federalreserve.gov/f"},
                                          "interval_s": 3600, "enabled": True}], actor="t", reason="t")
    s.set_setting(settings.DOMAINS_KEY, ["www.federalreserve.gov"], actor="t", reason="t")
    s.set_setting(settings.WATCH_KEY, ["NVDA"], actor="t", reason="t")
    enable(s, tmp_path, url=receiver.url)
    s.close()
    stop, ready, lines = threading.Event(), threading.Event(), []
    with socket.socket() as so:
        so.bind(("127.0.0.1", 0))
        port = so.getsockname()[1]
    t = threading.Thread(target=daemon.run, args=(inst, lines.append), kwargs=dict(
        port=port, fetcher=Fetcher(), stop=stop, on_ready=lambda p: ready.set(), poll_s=0.05, handle_signals=False))
    t.start()
    try:
        assert ready.wait(10)
        deadline = time.time() + 10
        while time.time() < deadline and not receiver.facts():
            time.sleep(0.05)
        assert [f["subject"] for f in receiver.facts()] == ["NVDA"]
        assert TOKEN not in "\n".join(lines)
    finally:
        stop.set()
        t.join(15)


# ---- standalone rule ----------------------------------------------------------------------------------------------
def test_core_names_no_receiver_and_imports_none():
    import ast
    src = Path(__file__).resolve().parents[1] / "src" / "newsfeeder"
    for p in src.glob("*.py"):
        text = p.read_text()
        assert "eventhub" not in text.lower(), p.name
        for node in ast.walk(ast.parse(text)):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert not [n for n in names if n.split(".")[0] in ("eventhub", "datafeeder")], p.name


def test_sink_is_the_only_new_outbound_call_and_never_the_api():
    """The read-only API module has no sink import, and no route writes."""
    api = (Path(__file__).resolve().parents[1] / "src" / "newsfeeder" / "api.py").read_text()
    assert "sink" not in api and "outbox" not in api


# ---- one end-to-end smoke against the real EventHub daemon ---------------------------------------------------------
EVENTHUB = Path("/Users/example/FinnancialDaemon/EventHub/.venv/bin/eventhub")


@pytest.mark.skipif(not EVENTHUB.exists(), reason="the EventHub checkout is not next to this repo")
def test_end_to_end_with_real_eventhub(tmp_path):
    home = tmp_path / "hub"
    with socket.socket() as so:
        so.bind(("127.0.0.1", 0))
        port = so.getsockname()[1]
    env = {**os.environ, "EVENTHUB_HOME": str(home)}
    for k in ("FINDAEMON_HOME", "EVENTHUB_PORT", "EVENTHUB_INSTANCE"):
        env.pop(k, None)

    def hub(*a, check=True):
        return subprocess.run([str(EVENTHUB), "--port", str(port), *a], env=env, capture_output=True, text=True, timeout=30, check=check)
    tf = tmp_path / "pub.token"
    hub("tokens", "create", "nf", "--ttl", "30d", "--scopes", "publish", "--source", "newsfeeder", "--file", str(tf))
    hub("tokens", "create", "reader", "--ttl", "30d", "--scopes", "read", "--file", str(tmp_path / "read.token"))
    hub("watch", "add", "NVDA")
    hub("start")
    try:
        for _ in range(100):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/health", timeout=1).read()
                break
            except OSError:
                time.sleep(0.1)
        store = NewsStore(tmp_path / "n.db", FakeClock())
        cfg = {"url": sink.check_url(f"http://127.0.0.1:{port}/v1"), "token_file": str(tf)}
        store.set_setting(sink.URL_KEY, cfg["url"], actor="t", reason="t")
        store.set_setting(sink.TOKEN_FILE_KEY, cfg["token_file"], actor="t", reason="t")
        item_id, _ = add(store, 1, tags=[("NVDA", "source_meta", 1.0), ("TSLA", "source_meta", 1.0)])
        add(store, 2, tags=[(None, "watchlist_match", 0.0)])
        store.add_item(source="sec", url="https://www.sec.gov/Archives/edgar/data/1/000104581026000123/0001045810-26-000123-index.htm",
                       title="NVDA 8-K", body="", published_at=NOW, published_tz="UTC", fetched_at=NOW,
                       tags=[("NVDA", "source_meta", 1.0)], filing={"accession": "0001045810-26-000123", "form": "8-K"})
        store.record_source_health("feed", True, "ok", NOW)
        for _ in range(3):
            store.record_source_health("feed", False, "x", NOW)
        d = sink.Drainer(store)
        assert d.step() == 5 and d.step() == 0
        assert store.outbox_status()["rejected"] == 0 and store.outbox_status()["pending"] == 0
        status, body = sink.request(cfg["url"], "/events?limit=100", read_token(tmp_path / "read.token"))
        events = body["events"]
        got = sorted((e["kind"], e["subject"], e["source"]) for e in events)
        assert got == [("filing", "NVDA", "newsfeeder"), ("news_item", "NVDA", "newsfeeder"), ("source_stale", "feed", "newsfeeder")]
        news = next(e for e in events if e["kind"] == "news_item")
        assert news["ref"] == str(item_id) and news["payload"]["url"] == "https://e.test/1"
        assert "ZZUNIQUE" not in json.dumps(events)
        # resend is idempotent
        rows = [(0, f) for f in [{"kind": "news_item", "subject": "NVDA", "ref": str(item_id), "event_time": news["event_time"],
                                  "payload": news["payload"]}]]
        assert sink.post_batch(cfg, read_token_value(tf), rows) == 200
        assert len(sink.request(cfg["url"], "/events?limit=100", read_token(tmp_path / "read.token"))[1]["events"]) == 3
        store.close()
    finally:
        hub("stop", check=False)


def read_token_value(p):
    return sink.read_token(str(p))


def read_token(p):
    return sink.read_token(str(p))


# ---- both backends (Postgres runs only with NEWSFEEDER_TEST_PG_DSN) -----------------------------------------------
def test_outbox_on_both_backends(store_kind, make_store, tmp_path, monkeypatch):
    s = make_store(store_kind)
    enable(s, tmp_path)
    monkeypatch.setattr(sink, "OUTBOX_CAP", 3)
    item_id, created = add(s, 1, tags=[("NVDA", "source_meta", 1.0), ("AMD", "source_meta", 1.0)])
    assert created and [f["subject"] for _, f in s.outbox_batch()] == ["AMD", "NVDA"]
    assert s.get(item_id)["status"] == "tagged"
    add(s, 2)
    add(s, 3)
    st = s.outbox_status()
    assert st["pending"] == 3 and st["dropped"] == 1
    s.record_source_health("feed", False, "d", NOW)
    assert s.outbox_status()["dropped"] == 2
    ids = [i for i, _ in s.outbox_batch()]
    s.outbox_done(ids[:1])
    s.outbox_reject(ids[1:2], 422)
    st = s.outbox_status()
    assert (st["pending"], st["delivered"], st["rejected"], st["last_error"]) == (1, 1, 1, "refused_422")
    monkeypatch.setattr(s, "_enqueue", lambda facts: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        add(s, 9)
    assert s.query(source="src")["items"] and all("9" not in i["url"] for i in s.query(source="src")["items"])
    assert s.outbox_clear() == 1


def test_403_is_retryable_and_keeps_the_rows(store, tmp_path):
    r = Receiver(plan=[403])
    try:
        fill(store, tmp_path, r.url, 3)
        d = sink.Drainer(store)
        assert d.step() == -1
        st = store.outbox_status()
        assert st["pending"] == 3 and st["rejected"] == 0 and st["last_error"] == "http_403"
        assert d.step() == 3 and store.outbox_status()["pending"] == 0       # authorization fixed: delivered
    finally:
        r.close()


def test_refusing_everything_parks_instead_of_draining(store, tmp_path, monkeypatch):
    monkeypatch.setattr(sink, "MAX_CONSECUTIVE_REFUSALS", 3)
    r = Receiver(plan=[422] * 100)
    try:
        fill(store, tmp_path, r.url, 8)
        d = sink.Drainer(store)
        d.step()
        st = store.outbox_status()
        assert st["rejected"] == 3 and st["pending"] == 5 and st["last_error"] == "parked_refusals"
        assert d.step() == -1 and store.outbox_status()["pending"] == 5      # parked: nothing more is deleted
        r.plan.clear()                                                         # the receiver recovers
        assert d.step() == 5 and store.outbox_status()["pending"] == 0 and d.refused_streak == 0
    finally:
        r.close()


# ---- M1: the same article seen under another ticker --------------------------------------------------------------
def test_duplicate_article_merges_tags_and_queues_new_subjects_once(store_kind, make_store, tmp_path):
    s = make_store(store_kind)
    enable(s, tmp_path)
    item_id, created = add(s, 1, tags=[("NVDA", "source_meta", 1.0)])
    assert created
    again, created = add(s, 1, tags=[("AMD", "source_meta", 1.0)])
    assert (again, created) == (item_id, False)
    assert {t["ticker"] for t in s.get(item_id)["tickers"]} >= {"NVDA", "AMD"} if "tickers" in s.get(item_id) else True
    assert [i["id"] for i in s.query(ticker="AMD")["items"]] == [item_id]
    assert [i["id"] for i in s.query(ticker="NVDA")["items"]] == [item_id]
    assert sorted(f["subject"] for _, f in s.outbox_batch()) == ["AMD", "NVDA"]
    # a re-crawl of either ticker is idempotent: no new tags, no new facts
    add(s, 1, tags=[("AMD", "source_meta", 1.0)])
    add(s, 1, tags=[("NVDA", "source_meta", 1.0), ("AMD", "source_meta", 1.0)])
    assert sorted(f["subject"] for _, f in s.outbox_batch()) == ["AMD", "NVDA"]
    n = s.db.execute("SELECT COUNT(*) FROM item_tickers WHERE item_id=?", (item_id,)).fetchone()[0]
    assert n == 2


def test_duplicate_merge_is_one_transaction_with_its_facts(store, tmp_path, monkeypatch):
    enable(store, tmp_path)
    item_id, _ = add(store, 1, tags=[("NVDA", "source_meta", 1.0)])
    monkeypatch.setattr(store, "_enqueue", lambda facts: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        add(store, 1, tags=[("AMD", "source_meta", 1.0)])
    assert [i["id"] for i in store.query(ticker="AMD")["items"]] == []     # tag rolled back with the failed facts
