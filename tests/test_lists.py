"""Ticker lists: store rules, union/dedupe with the legacy watchlist, tagging and feeds, CLI, read-only API and MCP tools."""
import asyncio
import io
import json
import threading
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from mcp import Client

from newsfeeder import api as news_api, cli as news_cli, lists, mcp_server, settings
from newsfeeder.api import NewsApp, NewsContext
from newsfeeder.auth import AuthStore
from newsfeeder.clock import FakeClock
from newsfeeder.config import get_instance
from newsfeeder.crawler import Crawler, SourceConfig
from newsfeeder.errors import NewsFeederError
from newsfeeder.sources import Response
from newsfeeder.store import NewsStore

pytestmark = pytest.mark.unit
T0 = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)
A = {"actor": "t", "reason": "t"}


@pytest.fixture
def store(make_store, store_kind):
    """Lists, tagging, export/import and the list filters run on SQLite and, when NEWSFEEDER_TEST_PG_DSN is set, PostgreSQL."""
    return make_store(store_kind, FakeClock(T0))


def add_item(store, n, tickers, minutes_ago=0):
    when = T0 - timedelta(minutes=minutes_ago)
    item_id, _ = store.add_item(source="rss", url=f"https://e.com/{n}", title=f"item {n}", body="", published_at=when,
                                published_tz="UTC", fetched_at=when)
    store.add_tickers(item_id, [(t, "watchlist_match", 0.9) for t in tickers] or [(None, "watchlist_match", 0.0)])
    return item_id


# ---- store rules ----------------------------------------------------------------------------------------------------
def test_create_names_and_duplicates(store):
    lists.create_list(store, "Favorites", "my picks", **A)
    assert lists.get_list(store, "favorites")["description"] == "my picks"
    for bad in ("", "1abc", "has space", "x" * 33, "UP!"):
        with pytest.raises(lists.ListsError):
            lists.create_list(store, bad, **A)
    with pytest.raises(lists.ListsError):
        lists.create_list(store, "favorites", **A)
    with pytest.raises(lists.ListsError):
        lists.create_list(store, "default", **A)


def test_symbols_are_validated_all_or_nothing(store):
    lists.create_list(store, "a", **A)
    with pytest.raises(NewsFeederError):
        lists.add_members(store, "a", ["nvda", "bad symbol!"], **A)
    assert lists.members(store, "a") == []
    assert lists.add_members(store, "a", ["nvda", "NVDA", "amd"], **A) == ["NVDA", "AMD"]
    assert lists.add_members(store, "a", ["NVDA"], **A) == []              # no change
    assert lists.list_symbols(store, "a") == ["AMD", "NVDA"]


def test_union_dedupes_symbols_across_lists_and_legacy(store):
    lists.create_list(store, "favorites", **A)
    lists.create_list(store, "semis", **A)
    lists.add_members(store, "favorites", ["NVDA", "AAPL"], **A)
    lists.add_members(store, "semis", ["NVDA", "AMD"], **A)
    store.set_setting(settings.WATCH_KEY, ["AAPL", "MSFT"], actor="t", reason="t")
    assert lists.watched_symbols(store) == ["AAPL", "AMD", "MSFT", "NVDA"]
    assert lists.lists_of(store, "NVDA") == ["favorites", "semis"]
    assert lists.lists_of(store, "AAPL") == ["default", "favorites"]
    store.set_setting(settings.NAMES_KEY, {"NVDA": ["Nvidia"]}, actor="t", reason="t")
    names = settings.watchlist_names(store)
    assert sorted(names) == ["AAPL", "AMD", "MSFT", "NVDA"] and names["NVDA"] == ["Nvidia"]


def test_remove_member_keeps_history_and_news(store):
    lists.create_list(store, "a", **A)
    lists.add_members(store, "a", ["NVDA", "AMD"], **A)
    add_item(store, 1, ["NVDA"])
    lists.remove_members(store, "a", ["NVDA"], **A)
    assert lists.list_symbols(store, "a") == ["AMD"]
    rows = lists.members(store, "a", history=True)
    assert [(r["symbol"], r["removed_at"] is not None) for r in rows] == [("AMD", False), ("NVDA", True)]
    assert "NVDA" not in lists.watched_symbols(store)
    assert store.get(1) is not None                                           # news untouched
    with pytest.raises(lists.ListsError):
        lists.remove_members(store, "a", ["NVDA"], **A)                       # not a member now
    lists.add_members(store, "a", ["NVDA"], **A)                              # can come back; old row stays
    assert len(lists.members(store, "a", history=True)) == 3


def test_remove_list_soft_removes_members_and_keeps_news(store):
    lists.create_list(store, "a", **A)
    lists.add_members(store, "a", ["NVDA"], **A)
    add_item(store, 1, ["NVDA"])
    lists.remove_list(store, "a", **A)
    assert lists.get_list(store, "a") is None and lists.watched_symbols(store) == []
    assert store.db.execute("SELECT removed_at FROM list_members").fetchone()["removed_at"] is not None
    assert store.get(1) is not None
    assert "NVDA" in lists.history(store)[0]["old_value"]


def test_rename_moves_members_and_history(store):
    lists.create_list(store, "old", **A)
    lists.create_list(store, "other", **A)
    lists.add_members(store, "old", ["NVDA"], **A)
    lists.rename_list(store, "old", "new", **A)
    assert lists.get_list(store, "old") is None and lists.list_symbols(store, "new") == ["NVDA"]
    with pytest.raises(lists.ListsError):
        lists.rename_list(store, "new", "other", **A)
    with pytest.raises(lists.ListsError):
        lists.rename_list(store, "new", "default", **A)
    with pytest.raises(lists.ListsError):
        lists.rename_list(store, "missing", "x", **A)


def test_every_change_is_audited_and_needs_actor_and_reason(store):
    lists.create_list(store, "a", **A)
    lists.add_members(store, "a", ["NVDA"], **A)
    lists.remove_members(store, "a", ["NVDA"], **A)
    assert len(lists.history(store)) == 3
    with pytest.raises(ValueError):
        lists.create_list(store, "b", actor="", reason="x")


def test_legacy_default_is_read_only_and_adopt_is_idempotent(store):
    assert lists.get_list(store, "default") is None                           # empty legacy list is not shown
    store.set_setting(settings.WATCH_KEY, ["NVDA", "AAPL"], actor="t", reason="t")
    assert lists.get_list(store, "default")["legacy"] is True
    assert lists.list_symbols(store, "default") == ["AAPL", "NVDA"]
    for fn in (lambda: lists.add_members(store, "default", ["X"], **A), lambda: lists.remove_list(store, "default", **A),
              lambda: lists.remove_members(store, "default", ["NVDA"], **A)):
        with pytest.raises(lists.ListsError):
            fn()
    assert lists.adopt_watch(store, "core", **A) == ["AAPL", "NVDA"]
    assert settings.stored_watch(store) == [] and lists.list_symbols(store, "core") == ["AAPL", "NVDA"]
    assert lists.watched_symbols(store) == ["AAPL", "NVDA"]                   # still watched, now through the list
    assert lists.adopt_watch(store, "core", **A) == []                        # second run: nothing to move
    assert lists.list_symbols(store, "core") == ["AAPL", "NVDA"]
    with pytest.raises(lists.ListsError):
        lists.adopt_watch(store, "default", **A)


def test_adopt_into_existing_list_merges(store):
    lists.create_list(store, "core", **A)
    lists.add_members(store, "core", ["MSFT"], **A)
    store.set_setting(settings.WATCH_KEY, ["NVDA"], actor="t", reason="t")
    lists.adopt_watch(store, "core", **A)
    assert lists.list_symbols(store, "core") == ["MSFT", "NVDA"]


def test_parse_symbols_and_all_or_nothing(store):
    assert lists.parse_symbols("nvda\n# comment\n amd, aapl  # tail\n\nNVDA\n") == ["NVDA", "AMD", "AAPL"]
    with pytest.raises(lists.ListsError):
        lists.parse_symbols("NVDA\nbad!symbol\n")


# ---- tagging and feeds see each symbol once -------------------------------------------------------------------------
RSS = """<rss><channel><item><title>Chip rally: NVDA and AMD up</title><link>https://x.test/a</link>
<pubDate>Mon, 05 Jan 2026 14:00:00 GMT</pubDate></item></channel></rss>"""


class Fetcher:
    def __init__(self):
        self.urls = []

    def fetch(self, req, validators=None):
        self.urls.append(req.url)
        return Response(200, RSS, {})


def test_symbol_in_two_lists_is_tagged_and_fetched_once(store):
    lists.create_list(store, "favorites", **A)
    lists.create_list(store, "semis", **A)
    lists.add_members(store, "favorites", ["NVDA"], **A)
    lists.add_members(store, "semis", ["NVDA", "AMD"], **A)
    store.set_setting(settings.WATCH_KEY, ["NVDA"], actor="t", reason="t")      # a third holder
    fetcher = Fetcher()
    cfg = SourceConfig("co", "company_rss", {"url_template": "https://x.test/{symbol}"}, 100, True)
    crawler = Crawler(store, fetcher, FakeClock(T0), [cfg], lambda: settings.watchlist_names(store))
    crawler.crawl_once()
    assert sorted(fetcher.urls) == ["https://x.test/AMD", "https://x.test/NVDA"]    # one request per symbol
    tags = [(t["ticker"], t["method"]) for it in store.query()["items"] for t in it["tickers"]]
    assert len(tags) == len(set(tags))                                         # NVDA tagged once per method


def test_list_member_is_tagged_in_plain_titles(store):
    lists.create_list(store, "semis", **A)
    lists.add_members(store, "semis", ["NVDA"], **A)
    fetcher = Fetcher()
    cfg = SourceConfig("r", "rss", {"url": "https://x.test/f"}, 100, True)
    Crawler(store, fetcher, FakeClock(T0), [cfg], lambda: settings.watchlist_names(store)).crawl_once()
    assert {t["ticker"] for t in store.query()["items"][0]["tickers"]} == {"NVDA"}


# ---- store filters --------------------------------------------------------------------------------------------------
def test_list_filter_uses_current_members(store):
    lists.create_list(store, "semis", **A)
    lists.add_members(store, "semis", ["NVDA", "AMD"], **A)
    a, b, c, d = add_item(store, 1, ["NVDA"], 4), add_item(store, 2, ["AMD", "AAPL"], 3), add_item(store, 3, ["AAPL"], 2), add_item(store, 4, [], 1)
    ids = lambda **kw: [i["id"] for i in store.query(**kw)["items"]]       # noqa: E731
    assert ids(list_name="semis") == [b, a]
    assert ids(list_name="semis", ticker="AMD") == [b]                        # combines with the ticker filter
    lists.remove_members(store, "semis", ["AMD"], **A)
    assert ids(list_name="semis") == [a]                                      # point of view: current members
    assert ids(list_name="nope") == []
    store.set_setting(settings.WATCH_KEY, ["AAPL"], actor="t", reason="t")
    assert ids(list_name="default") == [c, b]


def test_market_wide_filter(store):
    a, b, c = add_item(store, 1, ["NVDA"], 3), add_item(store, 2, [], 2), add_item(store, 3, [], 1)
    ids = lambda **kw: [i["id"] for i in store.query(**kw)["items"]]       # noqa: E731
    assert ids(market_wide=True) == [c, b]
    assert ids(market_wide=False) == [a]
    assert ids() == [c, b, a]
    assert ids(market_wide=True, source="rss", limit=1) == [c]


def test_schema_is_idempotent_and_keeps_lists(tmp_path):
    s = NewsStore(tmp_path / "news.db", FakeClock(T0))
    lists.create_list(s, "a", **A)
    s.close()
    s = NewsStore(tmp_path / "news.db", FakeClock(T0))
    assert lists.get_list(s, "a") is not None
    s.close()


# ---- CLI ------------------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, stdin=None, monkeypatch=None):
    if stdin is not None:
        monkeypatch.setattr("sys.stdin", io.StringIO(stdin))
    lines = []
    code = news_cli.run(news_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                        clock=FakeClock(T0))
    return code, "\n".join(lines)


def test_cli_manage_and_show(inst):
    assert cli(inst, "lists", "list") == (0, "no lists; create one with: lists create NAME")
    assert cli(inst, "lists", "create", "Favorites", "--description", "picks")[0] == 0
    assert cli(inst, "lists", "create", "semis")[0] == 0
    assert cli(inst, "lists", "add", "favorites", "nvda", "aapl")[0] == 0
    assert cli(inst, "lists", "add", "semis", "NVDA", "AMD")[0] == 0
    code, text = cli(inst, "lists", "show", "semis")
    assert code == 0 and "NVDA" in text and "also in: favorites" in text
    assert cli(inst, "lists", "remove", "semis", "AMD")[0] == 0
    code, text = cli(inst, "lists", "show", "semis", "--history")
    assert "AMD" in text and "removed" in text
    assert cli(inst, "lists", "rename", "semis", "chips")[0] == 0
    code, text = cli(inst, "lists", "list")
    assert "chips" in text and "favorites" in text and "semis" not in text
    assert cli(inst, "lists", "rm", "chips")[0] == 0
    assert cli(inst, "lists", "show", "chips")[0] == 2


def test_cli_errors(inst):
    assert cli(inst, "lists", "add", "nope", "NVDA")[0] == 2
    cli(inst, "lists", "create", "a")
    code, text = cli(inst, "lists", "add", "a", "bad symbol!")
    assert code == 2 and "invalid symbol" in text
    assert cli(inst, "lists", "create", "a")[0] == 2
    assert cli(inst, "lists", "create", "BAD NAME")[0] == 2
    assert cli(inst, "lists", "remove", "a", "NVDA")[0] == 2


def test_cli_legacy_and_adopt_watch(inst):
    cli(inst, "watch", "add", "NVDA")
    code, text = cli(inst, "lists", "list")
    assert "default" in text and "1 symbols" in text
    assert cli(inst, "lists", "add", "default", "AMD")[0] == 2
    assert cli(inst, "lists", "adopt-watch", "core")[0] == 0
    assert cli(inst, "watch", "list")[1].startswith("no watched symbols")
    code, text = cli(inst, "lists", "adopt-watch", "core")                  # idempotent
    assert code == 0 and "nothing to move" in text
    assert "NVDA" in cli(inst, "lists", "show", "core")[1]


def test_cli_export_import_round_trip(inst, monkeypatch, tmp_path):
    cli(inst, "lists", "create", "a")
    cli(inst, "lists", "add", "a", "NVDA", "AMD", "AAPL")
    code, exported = cli(inst, "lists", "export", "a")
    assert code == 0 and exported.splitlines() == ["AAPL", "AMD", "NVDA"]
    code, text = cli(inst, "lists", "import", "b", "-", stdin=exported + "\n", monkeypatch=monkeypatch)    # creates b
    assert code == 0 and "imported 3 new of 3" in text
    assert cli(inst, "lists", "export", "b")[1] == exported
    f = tmp_path / "syms.txt"
    f.write_text("# my list\nMSFT\nNVDA\n")
    assert cli(inst, "lists", "import", "b", str(f))[1] == "b: imported 1 new of 2 symbols"


def test_cli_import_is_all_or_nothing(inst, monkeypatch):
    code, text = cli(inst, "lists", "import", "b", stdin="NVDA\nbad!!\n", monkeypatch=monkeypatch)
    assert code == 2 and "nothing was imported" in text
    assert cli(inst, "lists", "show", "b")[0] == 2                            # not even the list was created
    assert cli(inst, "lists", "import", "default", stdin="NVDA\n", monkeypatch=monkeypatch)[0] == 2
    assert cli(inst, "lists", "import", "b", stdin="# nothing\n", monkeypatch=monkeypatch)[0] == 2


def test_cli_news_filters(inst):
    store = NewsStore(inst.news_db, FakeClock(T0))
    lists.create_list(store, "semis", **A)
    lists.add_members(store, "semis", ["NVDA"], **A)
    add_item(store, 1, ["NVDA"], 3)
    add_item(store, 2, ["AAPL"], 2)
    add_item(store, 3, [], 1)
    store.close()
    code, text = cli(inst, "news", "--list", "semis")
    assert code == 0 and "item 1" in text and "item 2" not in text
    code, text = cli(inst, "news", "--market-wide")
    assert "item 3" in text and "item 1" not in text
    assert cli(inst, "news", "--list", "nope")[0] == 2
    assert cli(inst, "news", "--market-wide", "--list", "semis")[0] == 2


# ---- REST (read-only) -----------------------------------------------------------------------------------------------
class Env:
    def __init__(self, tmp_path):
        self.clock = FakeClock(T0)
        self.store = NewsStore(tmp_path / "news.db", self.clock)
        a = AuthStore(tmp_path / "auth.db", self.clock)
        self.token = a.create("research", ["read:untrusted"], ttl="30d")[1]
        a.close()
        self.app = NewsApp(NewsContext(self.store, tmp_path / "auth.db", self.clock))
        lists.create_list(self.store, "semis", "chips", **A)
        lists.create_list(self.store, "empty", **A)
        lists.add_members(self.store, "semis", ["NVDA", "AMD"], **A)
        lists.remove_members(self.store, "semis", ["AMD"], **A)
        self.store.set_setting(settings.WATCH_KEY, ["AAPL"], actor="t", reason="t")
        add_item(self.store, 1, ["NVDA"], 3)
        add_item(self.store, 2, ["AAPL"], 2)
        add_item(self.store, 3, [], 1)

    def get(self, path, method="GET"):
        r = self.app.handle(method, path, {"Authorization": f"Bearer {self.token}"}, b"", "10.0.0.1")
        return r.status, r.body


@pytest.fixture
def env(tmp_path):
    e = Env(tmp_path)
    yield e
    e.store.close()


def test_api_lists_and_one_list(env):
    status, body = env.get("/v1/lists")
    assert status == 200
    rows = {r["name"]: r for r in body["lists"]}
    assert rows["semis"]["members"] == 1 and rows["empty"]["members"] == 0
    assert rows["default"]["legacy"] is True and rows["default"]["members"] == 1
    status, body = env.get("/v1/lists/semis")
    assert status == 200 and body["symbols"] == ["NVDA"] and [m["symbol"] for m in body["members"]] == ["NVDA"]
    status, body = env.get("/v1/lists/semis?history=true")
    assert [(m["symbol"], m["removed_at"] is not None) for m in body["members"]] == [("AMD", True), ("NVDA", False)]
    assert body["symbols"] == ["NVDA"]
    assert env.get("/v1/lists/default")[1]["legacy"] is True
    assert env.get("/v1/lists/nope")[0] == 404
    assert env.get("/v1/lists/Bad%20Name")[0] == 404
    assert env.get("/v1/lists/semis?history=maybe")[0] == 422
    assert env.get("/v1/lists/semis?x=1")[0] == 422
    assert env.get("/v1/lists?x=1")[0] == 422


def test_api_has_no_write_route_for_lists(env):
    for path in ("/v1/lists", "/v1/lists/semis"):
        for method in ("POST", "PUT", "DELETE", "PATCH"):
            assert env.get(path, method=method)[0] == 405
    assert all(r.method == "GET" for r in news_api.ROUTES)
    assert env.get("/v1/lists/semis", method="POST")[0] == 405


def test_api_requires_a_token_for_lists(env):
    r = env.app.handle("GET", "/v1/lists", {}, b"", "10.0.0.1")
    assert r.status == 401


def test_api_list_and_market_wide_filters(env):
    ids = lambda path: [i["id"] for i in env.get(path)[1]["items"]]       # noqa: E731
    assert ids("/v1/news?list=semis") == [1]
    assert ids("/v1/news?list=default") == [2]
    assert ids("/v1/news?list=empty") == []
    assert ids("/v1/news?market_wide=true") == [3]
    assert ids("/v1/news?market_wide=false") == [2, 1]
    assert ids("/v1/tickers/NVDA/news?list=semis") == [1]
    assert ids("/v1/tickers/AAPL/news?list=semis") == []
    assert env.get("/v1/news?list=nope")[0] == 404
    assert env.get("/v1/news?list=BAD NAME")[0] == 422
    assert env.get("/v1/news?market_wide=yes")[0] == 422
    assert env.get("/v1/news?market_wide=true&list=semis")[0] == 422
    assert env.get("/v1/news?market_wide=true&ticker=NVDA")[0] == 422
    assert env.get("/v1/tickers/NVDA/news?market_wide=true")[0] == 422        # not accepted on the ticker route


# ---- MCP ------------------------------------------------------------------------------------------------------------
TOKEN = "nf_abcdef012345_" + "b" * 40


def call(handler, name, args=None):
    rest = mcp_server.RestClient("http://feeder.test", TOKEN, transport=httpx.MockTransport(handler))

    async def go():
        async with Client(mcp_server.build_server(rest)) as client:
            return await client.call_tool(name, args or {})
    return asyncio.run(go())


def test_mcp_tools_for_lists_send_the_right_requests():
    seen = []

    def handler(request):
        seen.append(request.url)
        return httpx.Response(200, json={"lists": [], "items": [], "next_cursor": None})
    call(handler, "list_lists")
    call(handler, "get_list", {"name": "semis", "history": True})
    call(handler, "get_news", {"list": "semis", "market_wide": False})
    call(handler, "get_news", {"market_wide": True})
    call(handler, "get_ticker_news", {"symbol": "NVDA", "list": "semis"})
    assert [(u.path, dict(u.params)) for u in seen] == [
        ("/v1/lists", {}), ("/v1/lists/semis", {"history": "true"}),
        ("/v1/news", {"list": "semis", "market_wide": "false"}), ("/v1/news", {"market_wide": "true"}),
        ("/v1/tickers/NVDA/news", {"list": "semis"})]


def test_mcp_list_name_is_quoted_as_a_path_part():
    seen = []

    def handler(request):
        seen.append(request.url.raw_path.decode())
        return httpx.Response(404, json={"code": "not_found", "reason": "no such list", "rule": "r"})
    assert call(handler, "get_list", {"name": "../health"}).is_error
    assert seen == ["/v1/lists/..%2Fhealth"]


def test_mcp_end_to_end_over_real_http(env, tmp_path):
    server = news_api.make_server(NewsContext(env.store, tmp_path / "auth.db", env.clock))
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    try:
        rest = mcp_server.RestClient(f"http://127.0.0.1:{server.server_address[1]}", env.token)

        async def go(name, args=None):
            async with Client(mcp_server.build_server(rest)) as client:
                return json.loads((await client.call_tool(name, args or {})).content[0].text)
        assert {r["name"] for r in asyncio.run(go("list_lists"))["lists"]} == {"default", "empty", "semis"}
        assert asyncio.run(go("get_list", {"name": "semis"}))["symbols"] == ["NVDA"]
        assert [i["id"] for i in asyncio.run(go("get_news", {"list": "semis"}))["items"]] == [1]
        assert [i["id"] for i in asyncio.run(go("get_news", {"market_wide": True}))["items"]] == [3]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
