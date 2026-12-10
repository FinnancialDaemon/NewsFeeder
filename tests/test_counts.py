"""Daily news COUNTS (EODHD `/api/sentiments`): table, parser, collection, schedule, daemon job, REST and MCP.

No network: a mock transport answers. Counts are vendor mention counts (not relevance); `vendor_norm` is a vendor model score.
"""
import asyncio
import json
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from newsfeeder import api as news_api, cli as news_cli, counts, daemon, mcp_server, settings
from newsfeeder.api import NewsApp, NewsContext
from newsfeeder.auth import AuthStore
from newsfeeder.clock import FakeClock
from newsfeeder.config import get_instance
from newsfeeder.errors import FeedError
from newsfeeder.sources import HttpFetcher
from newsfeeder.store import NewsStore

pytestmark = pytest.mark.unit
TOKEN = "eodhd-SECRET-token-1234567890"
T0 = datetime(2026, 11, 20, 22, 0, tzinfo=timezone.utc)


def series(base, days=3, end="2026-11-20", norm=0.5):
    """Newest first, one row per day, like the real answer."""
    d = datetime.fromisoformat(end)
    return [{"date": (d - timedelta(days=i)).strftime("%Y-%m-%d"), "count": base + i, "normalized": norm} for i in range(days)]


class Vendor:
    """The mock EODHD /sentiments. `answer(symbols, params)` -> dict; default: every requested ticker gets a series."""

    def __init__(self, answer=None, status=200, raw=None):
        self.answer, self.status, self.raw, self.requests = answer, status, raw, []

    def __call__(self, request):
        self.requests.append(request)
        assert request.url.params.get("api_token") == TOKEN
        assert request.url.path == "/api/sentiments"
        if self.raw is not None:
            return httpx.Response(self.status, text=self.raw)
        codes = request.url.params["s"].split(",")
        body = self.answer(codes, dict(request.url.params)) if self.answer else {c: series(10) for c in codes}
        return httpx.Response(self.status, text=json.dumps(body))

    def fetcher(self, domains=("eodhd.com",)):
        return HttpFetcher(domains, client=httpx.Client(transport=httpx.MockTransport(self)), sleep=lambda s: None)


@pytest.fixture
def store(make_store, store_kind):
    return make_store(store_kind, FakeClock(T0))


def seed_list(store, symbols, name="news_intensity"):
    from newsfeeder import lists
    lists.create_list(store, name, "", actor="t", reason="t")
    lists.add_members(store, name, symbols, actor="t", reason="t")


def rows(store, symbol, **kw):
    return store.counts_asof([symbol], **kw)


# ---- parser ------------------------------------------------------------------------------------------------------
def test_parser_real_shaped_fixture():
    text = json.dumps({"AAPL.US": series(54, 2), "XLE.US": series(7, 2), "BRK-B.US": series(3, 1)})
    got = counts.parse_sentiments(text, ["AAPL", "XLE", "BRK-B"])
    assert set(got) == {"AAPL", "XLE", "BRK-B"}
    assert got["XLE"][0] == {"day": "2026-11-20", "count": 7, "vendor_norm": 0.5}
    assert [r["day"] for r in got["AAPL"]] == ["2026-11-20", "2026-11-19"]


def test_parser_null_normalized_and_missing_ticker_stays_missing():
    text = json.dumps({"XLE.US": [{"date": "2026-11-20", "count": 0, "normalized": None}]})
    got = counts.parse_sentiments(text, ["XLE", "XLK"])
    assert got["XLE"][0]["vendor_norm"] is None and got["XLE"][0]["count"] == 0
    assert "XLK" not in got                                         # missing is not zero


def test_parser_ignores_tickers_nobody_asked_for():
    text = json.dumps({"XLE.US": series(1, 1), "ZZZ.US": series(1, 1)})
    assert set(counts.parse_sentiments(text, ["XLE"])) == {"XLE"}


@pytest.mark.parametrize("bad", [
    "not json", "[]", "null", '"x"',
    '{"XLE.US": {"date": "2026-11-20"}}',                                              # not a list
    '{"XLE.US": ["x"]}',                                                              # row not a dict
    '{"XLE.US": [{"count": 1, "normalized": 0.1}]}',                                  # no date
    '{"XLE.US": [{"date": "20261120", "count": 1, "normalized": 0.1}]}',              # bad date
    '{"XLE.US": [{"date": "2026-13-45", "count": 1, "normalized": 0.1}]}',
    '{"XLE.US": [{"date": "2026-11-20", "count": -1, "normalized": 0.1}]}',           # negative
    '{"XLE.US": [{"date": "2026-11-20", "count": 1.5, "normalized": 0.1}]}',          # not an int
    '{"XLE.US": [{"date": "2026-11-20", "count": "3", "normalized": 0.1}]}',
    '{"XLE.US": [{"date": "2026-11-20", "count": true, "normalized": 0.1}]}',
    '{"XLE.US": [{"date": "2026-11-20", "count": 1, "normalized": "x"}]}',
    '{"XLE.US": [{"date": "2026-11-20", "count": 1, "normalized": NaN}]}',
    '{"XLE.US": [{"date": "2026-11-20", "count": 1, "normalized": Infinity}]}',
    '{"XLE.US": [{"date": "2026-11-20", "count": 1, "normalized": 0.1}, {"date": "2026-11-20", "count": 2, "normalized": 0.1}]}',   # duplicate day
    '{"XLE.LSE": [{"date": "2026-11-20", "count": 1, "normalized": 0.1}]}',           # not a US code
])
def test_parser_refuses_malformed_with_feed_error(bad):
    with pytest.raises(FeedError):
        counts.parse_sentiments(bad, ["XLE"])


def test_indices_and_futures_are_refused_as_symbols():
    for bad in ("_VIX", "^GSPC", "ES=F", "VOD.LSE", "AAPL.US"):
        with pytest.raises(FeedError):
            counts.eodhd_codes([bad])


def test_symbol_mapping_class_share():
    assert counts.eodhd_codes(["brk.b", "XLE"]) == {"BRK-B": "BRK-B.US", "XLE": "XLE.US"}


def test_all_zero_day_across_all_tickers_is_suspect_outage():
    body = {"XLE.US": [{"date": "2026-11-20", "count": 0, "normalized": None}, {"date": "2026-11-19", "count": 4, "normalized": 0.1}],
            "XLK.US": [{"date": "2026-11-20", "count": 0, "normalized": None}, {"date": "2026-11-19", "count": 0, "normalized": None}]}
    parsed = counts.parse_sentiments(json.dumps(body), ["XLE", "XLK"])
    flagged = counts.flag_outages(parsed, ["XLE", "XLK"])
    by = {(s, r["day"]): r["suspect_outage"] for s, rs in flagged.items() for r in rs}
    assert by[("XLE", "2026-11-20")] and by[("XLK", "2026-11-20")]
    assert not by[("XLE", "2026-11-19")] and not by[("XLK", "2026-11-19")]      # one ticker had news: a quiet day, not an outage


def test_a_missing_ticker_prevents_the_outage_flag():
    body = {"XLE.US": [{"date": "2026-11-20", "count": 0, "normalized": None}]}
    parsed = counts.parse_sentiments(json.dumps(body), ["XLE", "XLK"])
    assert not counts.flag_outages(parsed, ["XLE", "XLK"])["XLE"][0]["suspect_outage"]


# ---- table and versioning ----------------------------------------------------------------------------------------
def add(store, symbol, day, count, norm=0.5, *, at=None, retro=False, suspect=False):
    return store.add_count_versions([{"symbol": symbol, "day": day, "count": count, "vendor_norm": norm, "suspect_outage": suspect}],
                                    source="eodhd_sentiments", ingest_time=at or store.clock.now(), retro=retro)


def test_unchanged_count_adds_no_row_and_a_revision_adds_one(store):
    assert add(store, "XLE", "2026-11-19", 5) == (1, 0)
    store.clock.advance(hours=1)
    assert add(store, "XLE", "2026-11-19", 5) == (0, 1)                 # same count and norm: nothing new
    assert store.table_count("news_counts") == 1
    store.clock.advance(hours=1)
    assert add(store, "XLE", "2026-11-19", 7) == (1, 0)                 # revised
    assert store.table_count("news_counts") == 2
    assert rows(store, "XLE")[0]["count"] == 7
    store.clock.advance(hours=1)
    assert add(store, "XLE", "2026-11-19", 7, norm=0.9) == (1, 0)       # a changed vendor_norm is also a version
    assert store.table_count("news_counts") == 3
    assert add(store, "XLE", "2026-11-19", 7, norm=None) == (1, 0)


def test_a_suspect_outage_flag_that_turns_on_is_a_new_version_even_with_the_same_count(store):
    """Day D: XLE 3 and XLK 0 (no outage). Later XLE is revised to 0: now every ticker has 0, so XLK's unchanged row must carry the flag too."""
    t1 = store.clock.now()
    add(store, "XLK", "2026-11-19", 0, at=t1)
    t2 = t1 + timedelta(hours=1)
    assert add(store, "XLK", "2026-11-19", 0, at=t2, suspect=True) == (1, 0)
    assert rows(store, "XLK")[0]["suspect_outage"] == 1
    assert rows(store, "XLK", as_of=t1 + timedelta(minutes=1))[0]["suspect_outage"] == 0     # the older version is still what was known then
    t3 = t2 + timedelta(hours=1)
    assert add(store, "XLK", "2026-11-19", 0, at=t3, suspect=False) == (0, 1)                # a run over fewer tickers never clears a flag by itself
    assert rows(store, "XLK")[0]["suspect_outage"] == 1


def test_point_in_time_read_returns_the_older_version(store):
    t1 = store.clock.now()
    add(store, "XLE", "2026-11-19", 5, at=t1)
    t2 = t1 + timedelta(hours=2)
    add(store, "XLE", "2026-11-19", 9, at=t2)
    assert rows(store, "XLE", as_of=t1 + timedelta(hours=1))[0]["count"] == 5
    assert rows(store, "XLE", as_of=t2)[0]["count"] == 9
    assert rows(store, "XLE", as_of=t1 - timedelta(seconds=1)) == []      # not known yet
    assert rows(store, "XLE")[0]["count"] == 9                            # None = now (latest)


def test_read_filters_days_sorts_and_flags(store):
    add(store, "XLK", "2026-11-18", 1, retro=True)
    add(store, "XLE", "2026-11-19", 2)
    add(store, "XLE", "2026-11-18", 3, suspect=True)
    got = store.counts_asof(["XLK", "XLE"], day_from="2026-11-18", day_to="2026-11-19")
    assert [(r["symbol"], r["day"]) for r in got] == [("XLE", "2026-11-18"), ("XLE", "2026-11-19"), ("XLK", "2026-11-18")]
    assert got[0]["suspect_outage"] == 1 and got[2]["retro"] == 1 and got[1]["retro"] == 0
    assert [r["day"] for r in store.counts_asof(["XLE"], day_from="2026-11-19")] == ["2026-11-19"]
    assert [r["day"] for r in store.counts_asof(["XLE"], day_to="2026-11-18")] == ["2026-11-18"]


def test_batch_insert_counts_new_and_unchanged(store):
    batch = [{"symbol": "XLE", "day": "2026-11-19", "count": 1, "vendor_norm": None, "suspect_outage": False},
             {"symbol": "XLE", "day": "2026-11-20", "count": 2, "vendor_norm": None, "suspect_outage": False}]
    assert store.add_count_versions(batch, source="eodhd_sentiments", ingest_time=T0, retro=False) == (2, 0)
    assert store.add_count_versions(batch, source="eodhd_sentiments", ingest_time=T0, retro=False) == (0, 2)


def test_news_counts_in_migration_tables_and_snapshot_checks(tmp_path):
    from newsfeeder import migrate
    assert "news_counts" in migrate.NEWS
    path = tmp_path / "news.db"
    s = NewsStore(path, FakeClock(T0))
    add(s, "XLE", "2026-11-19", 5)
    s.close()
    db = sqlite3.connect(path)
    try:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)] and db.execute("PRAGMA foreign_key_check").fetchall() == []
        names = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"items", "item_tickers", "facts", "items_fts", "source_health", "news_counts"} <= names
    finally:
        db.close()


def test_old_database_gains_the_table_and_read_only_open_is_safe(tmp_path):
    from newsfeeder import migrate
    path = tmp_path / "old.db"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, url TEXT NOT NULL UNIQUE, title TEXT NOT NULL,"
               " body TEXT NOT NULL DEFAULT '', published_at TEXT, published_tz TEXT, fetched_at TEXT NOT NULL, sort_at TEXT NOT NULL,"
               " raw_hash TEXT NOT NULL, lang TEXT, status TEXT NOT NULL DEFAULT 'new')")
    db.commit()
    db.close()
    ro = NewsStore(path, FakeClock(T0), readonly=True)
    try:
        assert ro.table_count("news_counts") == 0
        assert list(ro.stream_rows("news_counts", migrate.NEWS["news_counts"][0], "id")) == []
    finally:
        ro.close()
    s = NewsStore(path, FakeClock(T0))
    try:
        assert add(s, "XLE", "2026-11-19", 5) == (1, 0)
    finally:
        s.close()


def test_migrate_copies_news_counts_between_backends(tmp_path, pg_dsn, monkeypatch):
    """sqlite -> postgres through the table list (the row count is verified by migrate)."""
    from newsfeeder import migrate
    from newsfeeder.pgstore import PostgresNewsStore
    src = NewsStore(tmp_path / "a.db", FakeClock(T0))
    add(src, "XLE", "2026-11-19", 5)
    add(src, "XLE", "2026-11-19", 6, at=T0 + timedelta(hours=1))
    cols, order = migrate.NEWS["news_counts"]
    batches = list(src.stream_rows("news_counts", cols, order))
    schema = f"nftest_counts_{time.time_ns()}"
    dst = PostgresNewsStore(pg_dsn, schema, FakeClock(T0))
    try:
        with dst.db:
            for b in batches:
                dst.import_rows("news_counts", cols, b)
            dst.finish_import(["news_counts"])
        assert dst.table_count("news_counts") == 2 and dst.counts_asof(["XLE"])[0]["count"] == 6
        add(dst, "XLE", "2026-11-19", 8)                                   # the identity counter moved past the copied ids
    finally:
        dst.close()
        src.close()
        import psycopg
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


# ---- collection --------------------------------------------------------------------------------------------------
def run(store, vendor, symbols, *, retro, days=14, token=TOKEN):
    return counts.run_counts(store, vendor.fetcher(), symbols, days=days, retro=retro, token=token, clock=store.clock)


def test_request_shape_token_only_in_params(store):
    vendor = Vendor()
    rep = run(store, vendor, ["XLE", "BRK.B"], retro=False)
    (req,) = vendor.requests
    p = req.url.params
    assert req.url.host == "eodhd.com" and p["s"] == "BRK-B.US,XLE.US" and p["fmt"] == "json"
    assert (p["from"], p["to"]) == ("2026-11-06", "2026-11-20")           # last 14 days
    assert rep.requests == 1 and rep.symbols == 2 and rep.new == 6 and rep.unchanged == 0


def test_batches_of_at_most_50(store):
    vendor = Vendor()
    syms = [f"T{i:03d}" for i in range(120)]
    rep = run(store, vendor, syms, retro=False)
    sizes = [len(r.url.params["s"].split(",")) for r in vendor.requests]
    assert sizes == [50, 50, 20] and rep.requests == 3 and rep.symbols == 120


def test_collect_is_idempotent_and_retro_flag(store):
    vendor = Vendor()
    run(store, vendor, ["XLE"], retro=True, days=30)
    assert all(r["retro"] == 1 for r in rows(store, "XLE"))
    n = store.table_count("news_counts")
    rep = run(store, vendor, ["XLE"], retro=True, days=30)
    assert rep.new == 0 and rep.unchanged == 3 and store.table_count("news_counts") == n
    rep = run(store, vendor, ["XLE"], retro=False)                         # same values from a scheduled run: still no new row
    assert rep.new == 0 and all(r["retro"] == 1 for r in rows(store, "XLE"))


def test_scheduled_run_stores_retro_zero_and_a_revision_is_a_new_version(store):
    run(store, Vendor(), ["XLE"], retro=False)
    assert all(r["retro"] == 0 for r in rows(store, "XLE"))
    revised = Vendor(lambda codes, p: {c: [{"date": "2026-11-20", "count": 99, "normalized": 0.5}] for c in codes})
    store.clock.advance(days=1)
    rep = run(store, revised, ["XLE"], retro=False)
    assert rep.new == 1
    assert [r["count"] for r in store.counts_asof(["XLE"], day_from="2026-11-20")] == [99]
    assert store.counts_asof(["XLE"], day_from="2026-11-20", as_of=T0 + timedelta(hours=1))[0]["count"] == 10


def test_ingest_time_is_our_fetch_time(store):
    run(store, Vendor(), ["XLE"], retro=True)
    assert rows(store, "XLE")[0]["ingest_time"].startswith("2026-11-20T22:00:00")


def test_outage_rows_are_stored_flagged(store):
    zero = Vendor(lambda codes, p: {c: [{"date": "2026-11-20", "count": 0, "normalized": None}] for c in codes})
    run(store, zero, ["XLE", "XLK"], retro=False)
    assert [r["suspect_outage"] for r in store.counts_asof(["XLE", "XLK"])] == [1, 1]


def test_malformed_answer_stores_nothing_and_leaks_no_token(store):
    bad = Vendor(raw="<html>oops</html>")
    with pytest.raises(FeedError) as e:
        run(store, bad, ["XLE"], retro=False)
    assert TOKEN not in str(e.value) and store.table_count("news_counts") == 0


def test_a_bad_later_batch_stores_nothing_from_the_earlier_ones(store):
    def answer(codes, p):
        return {c: series(1) for c in codes} if "T000.US" in codes else {"T055.US": [{"date": "bad", "count": 1, "normalized": 0}]}
    with pytest.raises(FeedError):
        run(store, Vendor(answer), [f"T{i:03d}" for i in range(60)], retro=False)
    assert store.table_count("news_counts") == 0


def test_missing_ticker_in_the_answer_is_not_stored_as_zero(store):
    vendor = Vendor(lambda codes, p: {"XLE.US": series(5, 1)})
    rep = run(store, vendor, ["XLE", "XLK"], retro=False)
    assert rep.new == 1 and rows(store, "XLK") == [] and rep.missing == ["XLK"]


@pytest.mark.parametrize("status", [401, 402, 403])
def test_account_status_hints_without_the_token(store, status):
    vendor = Vendor(status=status, raw="{}")
    with pytest.raises(FeedError) as e:
        run(store, vendor, ["XLE"], retro=False)
    text = str(e.value)
    assert f"HTTP {status}" in text and "subscription" in text and TOKEN not in text


def test_domain_not_allowed_names_the_command(store):
    with pytest.raises(FeedError) as e:
        counts.run_counts(store, Vendor().fetcher(domains=()), ["XLE"], days=14, retro=False, token=TOKEN, clock=store.clock)
    assert "newsfeeder domains allow eodhd.com" in str(e.value) and TOKEN not in str(e.value)


def test_request_repr_hides_the_token():
    from newsfeeder.sources import Request
    assert TOKEN not in repr(Request("https://eodhd.com/api/sentiments", {"api_token": TOKEN}))


def test_symbols_in_the_list_only_and_unsupported_members_are_skipped(store):
    seed_list(store, ["XLE", "XLK", "VOD.LSE"])
    syms, skipped = counts.list_symbols(store)
    assert syms == ["XLE", "XLK"] and skipped == ["VOD.LSE"]
    from newsfeeder import lists
    lists.remove_members(store, "news_intensity", ["XLK"], actor="t", reason="t")
    assert counts.list_symbols(store)[0] == ["XLE"]


def test_collect_fetches_list_members_only_and_never_a_lookup_symbol(store):
    seed_list(store, ["XLE", "XLK"])
    other = "AAPL"
    vendor = Vendor()
    rep = counts.collect(store, vendor.fetcher(), token=TOKEN, clock=store.clock)
    asked = {c for r in vendor.requests for c in r.url.params["s"].split(",")}
    assert asked == {"XLE.US", "XLK.US"} and f"{other}.US" not in asked and rep.symbols == 2
    from newsfeeder import lists
    assert lists.list_symbols(store, "news_intensity") == ["XLE", "XLK"]       # nothing added behind the user's back


def test_collect_with_no_list_or_empty_list_is_a_clear_error(store):
    with pytest.raises(FeedError, match="news_intensity"):
        counts.collect(store, Vendor().fetcher(), token=TOKEN, clock=store.clock)


# ---- schedule ----------------------------------------------------------------------------------------------------
def test_schedule_validation(store):
    ok = counts.make_schedule("20:30", "America/New_York", "mon-fri")
    assert ok == {"at": "20:30", "tz": "America/New_York", "weekdays": ["mon", "tue", "wed", "thu", "fri"]}
    assert counts.make_schedule("06:05", "UTC", "sat,mon")["weekdays"] == ["mon", "sat"]
    assert counts.make_schedule("06:05", "UTC", "fri-mon")["weekdays"] == ["mon", "fri", "sat", "sun"]
    for at in ("25:00", "20:60", "8:30", "20:30:00", "", "ab:cd", None):
        with pytest.raises(FeedError):
            counts.make_schedule(at, "UTC", "mon")
    for tz in ("Mars/Base", "", "../etc/passwd", None):
        with pytest.raises(FeedError):
            counts.make_schedule("10:00", tz, "mon")
    for wd in ("", "funday", "mon-xyz", "mon,,tue", None):
        with pytest.raises(FeedError):
            counts.make_schedule("10:00", "UTC", wd)


def test_there_is_no_default_schedule(store):
    assert counts.get_schedule(store) is None
    assert counts.due(store, T0) is False


def test_set_show_clear_schedule_state_is_in_the_database(store):
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")
    assert counts.get_schedule(store)["at"] == "20:30"
    assert store.get_setting("counts.schedule")["tz"] == "America/New_York"
    counts.clear_schedule(store, actor="t")
    assert counts.get_schedule(store) is None


def ny(y, m, d, hh, mm):
    from zoneinfo import ZoneInfo
    return datetime(y, m, d, hh, mm, tzinfo=ZoneInfo("America/New_York")).astimezone(timezone.utc)


def test_due_logic_once_per_day_weekdays_and_zone(store):
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")
    fri = (2026, 11, 20)                                                    # a Friday
    assert counts.due(store, ny(*fri, 20, 29)) is False                      # before the time
    assert counts.due(store, ny(*fri, 20, 30)) is True
    counts.mark_ran(store, ny(*fri, 20, 31))
    assert counts.due(store, ny(*fri, 23, 59)) is False                      # once per day
    assert counts.due(store, ny(2026, 11, 21, 21, 0)) is False               # Saturday: not a weekday
    assert counts.due(store, ny(2026, 11, 22, 21, 0)) is False               # Sunday
    assert counts.due(store, ny(2026, 11, 23, 20, 29)) is False              # Monday, early
    assert counts.due(store, ny(2026, 11, 23, 20, 31)) is True               # Monday after the time: runs


def test_due_uses_the_zone_day_not_the_utc_day(store):
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")
    late = ny(2026, 11, 20, 20, 45)                                          # 01:45 UTC on Saturday
    assert late.weekday() == 5 and counts.due(store, late) is True           # still Friday in New York


def test_restart_after_the_time_runs_once_and_a_restart_after_a_run_does_not_rerun(store):
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")
    assert counts.due(store, ny(2026, 11, 20, 22, 0)) is True                # daemon was down at 20:30, starts at 22:00: catch up
    counts.mark_ran(store, ny(2026, 11, 20, 22, 0))
    path = store.get_setting("counts.last_run_day")
    assert path == "2026-11-20"                                              # in the database, so a restart remembers
    assert counts.due(store, ny(2026, 11, 20, 22, 30)) is False


def test_dst_zone_with_the_same_wall_clock(store):
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")
    summer = ny(2026, 7, 15, 20, 30)
    assert counts.due(store, summer) is True and counts.due(store, summer - timedelta(minutes=1)) is False


# ---- the job the daemon runs -------------------------------------------------------------------------------------
def make_job(store, vendor, clock=None, instance=None):
    return counts.CountsJob(store, clock or store.clock, lambda: vendor.fetcher(), lambda: TOKEN, out=lambda t: None)


def test_job_does_nothing_without_a_schedule(store):
    seed_list(store, ["XLE"])
    vendor = Vendor()
    assert make_job(store, vendor).tick() is None and vendor.requests == []


def test_job_runs_once_when_due_then_not_again_and_records_health(store):
    seed_list(store, ["XLE"])
    clock = FakeClock(ny(2026, 11, 20, 20, 0))
    store.clock = clock
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")
    vendor = Vendor()
    job = make_job(store, vendor, clock)
    assert job.tick() is None
    clock.advance(minutes=40)
    rep = job.tick()
    assert rep is not None and rep.new == 3 and len(vendor.requests) == 1
    assert job.tick() is None and len(vendor.requests) == 1
    health = {h["source"]: h for h in store.source_health()}
    assert health["eodhd_counts"]["ok"] is True
    job2 = make_job(store, vendor, clock)                                    # a restarted daemon: a new job object
    clock.advance(minutes=30)
    assert job2.tick() is None and len(vendor.requests) == 1
    clock.advance(days=1)                                                    # Saturday: not a weekday
    assert job2.tick() is None
    clock.advance(days=2)                                                    # Monday 21:xx: runs again
    assert job2.tick() is not None and len(vendor.requests) == 2


def test_failing_job_is_isolated_logged_and_not_retried_the_same_day(store):
    seed_list(store, ["XLE"])
    clock = FakeClock(ny(2026, 11, 20, 21, 0))
    store.clock = clock
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")
    vendor = Vendor(status=402, raw="{}")
    lines = []
    job = counts.CountsJob(store, clock, lambda: vendor.fetcher(), lambda: TOKEN, out=lines.append)
    assert job.tick() is None                                                # no exception escapes
    assert len(vendor.requests) == 1 and any("HTTP 402" in x for x in lines) and not any(TOKEN in x for x in lines)
    h = {x["source"]: x for x in store.source_health()}["eodhd_counts"]
    assert h["ok"] is False and TOKEN not in h["detail"]
    clock.advance(minutes=5)
    job.tick()
    assert len(vendor.requests) == 1


def test_missing_token_or_list_is_a_recorded_failure_not_a_crash(store):
    clock = FakeClock(ny(2026, 11, 20, 21, 0))
    store.clock = clock
    counts.set_schedule(store, counts.make_schedule("20:30", "America/New_York", "mon-fri"), actor="t")

    def no_token():
        from newsfeeder.errors import ConfigError
        raise ConfigError("no EODHD token")
    job = counts.CountsJob(store, clock, lambda: Vendor().fetcher(), no_token, out=lambda t: None)
    assert job.tick() is None
    assert {x["source"]: x for x in store.source_health()}["eodhd_counts"]["ok"] is False


def test_daemon_counts_failure_never_stops_the_news_crawl(temp_home):
    """The real daemon thread: a counts job that raises must not stop `crawler.tick`."""
    inst = get_instance("paper", temp_home)
    s = NewsStore(inst.news_db, FakeClock(T0))
    s.close()
    ticks, boom = [], []

    class Crawl:
        def tick(self):
            ticks.append(1)

    class BadJob:
        def tick(self):
            boom.append(1)
            raise RuntimeError("boom")

    stop = threading.Event()
    store = NewsStore(inst.news_db, FakeClock(T0))
    lines = []
    t = threading.Thread(target=daemon._crawl_loop, args=(Crawl(), BadJob(), store, stop, 0.01, lines.append))
    t.start()
    deadline = time.time() + 5
    while len(ticks) < 3 and time.time() < deadline:
        time.sleep(0.01)
    stop.set()
    t.join(5)
    store.close()
    assert len(ticks) >= 3 and len(boom) >= 3 and any("counts" in x for x in lines)


def test_daemon_run_wires_the_counts_job(temp_home, monkeypatch):
    """daemon.run builds a CountsJob over the user's stored schedule; with none set it never calls the vendor."""
    inst = get_instance("paper", temp_home)
    calls = []

    class Fetcher:
        def fetch(self, req, validators=None):
            calls.append(req.url)
            raise AssertionError("nothing may be fetched: no source enabled and no counts schedule")
    stop, ready, lines = threading.Event(), threading.Event(), []
    th = threading.Thread(target=lambda: daemon.run(inst, lines.append, port=0, fetcher=Fetcher(), stop=stop,
                                                    on_ready=lambda p: ready.set(), poll_s=0.02, handle_signals=False))
    th.start()
    assert ready.wait(10)
    time.sleep(0.2)
    stop.set()
    th.join(15)
    assert calls == [] and not th.is_alive()


# ---- CLI ---------------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None, clock=None):
    lines = []
    code = news_cli.run(news_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                        clock=clock or FakeClock(T0), fetcher=fetcher)
    return code, "\n".join(lines)


def ready(inst, mode=0o600, allow=True):
    inst.secrets_dir.mkdir(parents=True, exist_ok=True)
    f = inst.secrets_dir / "eodhd.token"
    f.write_text(TOKEN)
    f.chmod(mode)
    if allow:
        assert cli(inst, "domains", "allow", "eodhd.com")[0] == 0


def test_cli_collect_and_show(inst):
    ready(inst)
    assert cli(inst, "lists", "create", "news_intensity")[0] == 0
    assert cli(inst, "lists", "add", "news_intensity", "XLE", "XLK")[0] == 0
    vendor = Vendor()
    code, text = cli(inst, "counts", "collect", fetcher=vendor.fetcher())
    assert code == 0 and TOKEN not in text and "requests 1" in text and "new 6" in text
    code, text = cli(inst, "counts", "show", "XLE", "--from", "2026-11-19")
    assert code == 0 and "XLE" in text and "2026-11-20" in text and "2026-11-18" not in text and "vendor model score" in text
    code, text = cli(inst, "counts", "show", "XLE", "--as-of", "2026-11-01T00:00:00Z")
    assert code == 0 and "2026-11-20" not in text


def test_cli_backfill_default_list_explicit_symbols_and_retro(inst):
    ready(inst)
    cli(inst, "lists", "create", "news_intensity")
    cli(inst, "lists", "add", "news_intensity", "XLE")
    vendor = Vendor()
    code, text = cli(inst, "counts", "backfill", "--days", "50", fetcher=vendor.fetcher())
    assert code == 0 and vendor.requests[0].url.params["s"] == "XLE.US" and vendor.requests[0].url.params["from"] == "2026-10-01"
    code, text = cli(inst, "counts", "backfill", "--days", "50", "AAPL", fetcher=vendor.fetcher())      # explicit symbol, not in the list
    assert code == 0 and vendor.requests[-1].url.params["s"] == "AAPL.US"
    code, text = cli(inst, "lists", "show", "news_intensity")
    assert "AAPL" not in text                                                                          # never added to the list
    code, text = cli(inst, "counts", "show", "XLE")
    assert "retro" in text
    code, text = cli(inst, "counts", "backfill", "--days", "50", fetcher=vendor.fetcher())
    assert "new 0" in text                                                                              # idempotent


@pytest.mark.parametrize("args", [["backfill", "--days", "0"], ["backfill", "--days", "5000"], ["backfill", "--days", "5", "_VIX"],
                                  ["backfill", "--days", "5", "ES=F"], ["show", "bad symbol"]])
def test_cli_bad_input_is_refused_before_any_request(inst, args):
    ready(inst)
    vendor = Vendor()
    code, text = cli(inst, "counts", *args, fetcher=vendor.fetcher())
    assert code != 0 and text.startswith("error:") and vendor.requests == []


def test_cli_collect_without_a_list_is_a_clear_error(inst):
    ready(inst)
    code, text = cli(inst, "counts", "collect", fetcher=Vendor().fetcher())
    assert code != 0 and "news_intensity" in text and "lists create" in text


def test_cli_domain_not_allowed_and_token_problems(inst):
    inst.secrets_dir.mkdir(parents=True)
    (inst.secrets_dir / "eodhd.token").write_text(TOKEN)
    (inst.secrets_dir / "eodhd.token").chmod(0o600)
    cli(inst, "lists", "create", "news_intensity")
    cli(inst, "lists", "add", "news_intensity", "XLE")
    code, text = cli(inst, "counts", "collect")
    assert code == 1 and "newsfeeder domains allow eodhd.com" in text and TOKEN not in text
    s = NewsStore(inst.news_db, FakeClock())
    try:
        assert settings.stored_domains(s) == []
    finally:
        s.close()
    assert cli(inst, "domains", "allow", "eodhd.com")[0] == 0
    (inst.secrets_dir / "eodhd.token").chmod(0o644)
    code, text = cli(inst, "counts", "collect", fetcher=Vendor().fetcher())
    assert code == 1 and "mode 600" in text and TOKEN not in text
    (inst.secrets_dir / "eodhd.token").unlink()
    code, text = cli(inst, "counts", "collect", fetcher=Vendor().fetcher())
    assert code == 1 and "eodhd.token" in text


@pytest.mark.parametrize("status", [401, 402, 403])
def test_cli_status_hints(inst, status):
    ready(inst)
    cli(inst, "lists", "create", "news_intensity")
    cli(inst, "lists", "add", "news_intensity", "XLE")
    code, text = cli(inst, "counts", "collect", fetcher=Vendor(status=status, raw="{}").fetcher())
    assert code == 1 and "subscription" in text and TOKEN not in text


def test_cli_schedule_set_show_clear(inst):
    code, text = cli(inst, "counts", "schedule", "show")
    assert code == 0 and "no schedule" in text.lower() and "nothing runs" in text.lower()
    code, text = cli(inst, "counts", "schedule", "set", "--at", "20:30", "--tz", "America/New_York", "--weekdays", "mon-fri")
    assert code == 0 and "20:30" in text and "America/New_York" in text
    code, text = cli(inst, "counts", "schedule", "show")
    assert "20:30" in text and "mon,tue,wed,thu,fri" in text
    for bad in (["--at", "99:00", "--tz", "UTC", "--weekdays", "mon"], ["--at", "10:00", "--tz", "Nope/Zone", "--weekdays", "mon"],
                ["--at", "10:00", "--tz", "UTC", "--weekdays", "someday"]):
        code, text = cli(inst, "counts", "schedule", "set", *bad)
        assert code != 0 and text.startswith("error:")
    assert "20:30" in cli(inst, "counts", "schedule", "show")[1]                 # a refused set changed nothing
    assert cli(inst, "counts", "schedule", "clear")[0] == 0
    assert "no schedule" in cli(inst, "counts", "schedule", "show")[1].lower()


def test_cli_schedule_set_needs_all_three_flags(inst):
    with pytest.raises(SystemExit):
        news_cli.build_parser().parse_args(["counts", "schedule", "set", "--at", "10:00"])


# ---- REST and MCP ------------------------------------------------------------------------------------------------
@pytest.fixture
def api(tmp_path, store):
    auth = tmp_path / "auth.db"
    a = AuthStore(auth, store.clock)
    tokens = {"research": a.create("research", ["read", "read:untrusted"], ttl="30d")[1], "desk": a.create("desk", ["read"], ttl="30d")[1]}
    a.close()
    app = NewsApp(NewsContext(store, auth, store.clock))

    def get(path, who="research", method="GET", body=b""):
        r = app.handle(method, path, {"Authorization": f"Bearer {tokens[who]}"} if who else {}, body, "10.0.0.1")
        return r.status, r.body
    return store, get


FIELDS = {"symbol", "day", "count", "vendor_norm", "vendor", "source", "ingest_time", "retro", "suspect_outage"}


def test_rest_contract_fields_sorting_and_note(api):
    s, get = api
    add(s, "XLK", "2026-11-19", 4, retro=True)
    add(s, "XLE", "2026-11-20", 2, norm=None)
    add(s, "XLE", "2026-11-19", 3, suspect=True)
    status, body = get("/v1/counts?symbols=xle,XLK&from=2026-11-01")
    assert status == 200
    assert [(r["symbol"], r["day"]) for r in body["counts"]] == [("XLE", "2026-11-19"), ("XLE", "2026-11-20"), ("XLK", "2026-11-19")]
    r0, r1, r2 = body["counts"]
    assert set(r0) == FIELDS and r0["vendor"] == "eodhd" and r0["source"] == "eodhd_sentiments"
    assert r0["suspect_outage"] is True and r0["retro"] is False and r2["retro"] is True and r1["vendor_norm"] is None
    assert isinstance(r0["count"], int) and r0["ingest_time"].endswith("Z")
    assert "as_of" in body and "not relevance" in body["note"] and "vendor model score" in body["note"]


def test_rest_date_range_and_as_of(api):
    s, get = api
    t1 = T0
    add(s, "XLE", "2026-11-19", 5, at=t1)
    add(s, "XLE", "2026-11-19", 8, at=t1 + timedelta(hours=3))
    add(s, "XLE", "2026-11-10", 1, at=t1)
    assert [r["day"] for r in get("/v1/counts?symbols=XLE&from=2026-11-15&to=2026-11-20")[1]["counts"]] == ["2026-11-19"]
    assert get("/v1/counts?symbols=XLE&from=2026-11-15")[1]["counts"][0]["count"] == 8
    old = get("/v1/counts?symbols=XLE&from=2026-11-15&as_of=2026-11-20T23:00:00Z")[1]
    assert old["counts"][0]["count"] == 5 and old["as_of"].startswith("2026-11-20T23:00:00")
    assert get("/v1/counts?symbols=XLE&from=2026-11-15&as_of=2026-11-20T21:00:00%2B00:00")[1]["counts"] == []


@pytest.mark.parametrize("query", [
    "", "symbols=", "symbols=,,", "symbols=XLE&x=1", "symbols=ES%3DF", "symbols=A B",
    "symbols=XLE&from=2026-1-1", "symbols=XLE&from=20261120", "symbols=XLE&to=nope", "symbols=XLE&from=2026-11-20&to=2026-11-01",
    "symbols=XLE&from=2025-01-01&to=2026-11-20",                      # range above 400 days
    "symbols=XLE&as_of=2026-11-20T00:00:00",                          # no zone
    "symbols=XLE&as_of=garbage",
    "symbols=" + ",".join(f"S{i}" for i in range(101)),               # more than 100
])
def test_rest_validation_errors_are_422(api, query):
    assert api[1]("/v1/counts?" + query)[0] == 422


def test_rest_accepts_exactly_100_symbols_and_400_days(api):
    _, get = api
    assert get("/v1/counts?from=2026-11-01&symbols=" + ",".join(f"S{i}" for i in range(100)))[0] == 200
    assert get("/v1/counts?symbols=XLE&from=2025-10-16&to=2026-11-20")[0] == 200            # 400 days apart
    assert get("/v1/counts?symbols=XLE&from=2025-10-15&to=2026-11-20")[0] == 422


def test_rest_scope_auth_and_no_write(api):
    s, get = api
    assert get("/v1/counts?symbols=XLE", who="desk")[0] == 403 and get("/v1/counts?symbols=XLE", who=None)[0] == 401
    for method in ("POST", "PUT", "DELETE", "PATCH"):
        status, body = get("/v1/counts?symbols=XLE", method=method, body=b'{"symbol":"XLE"}')
        assert status == 405 and body["code"] == "method_not_allowed"
    assert s.table_count("news_counts") == 0


def test_rest_route_is_get_only_and_in_the_table():
    assert any(r["path"] == "/v1/counts" and r["method"] == "GET" for r in NewsApp.route_table())


def _rest_for_mcp(handler):
    return mcp_server.RestClient("http://feeder.test", "nf_abcdef012345_" + "b" * 40, transport=httpx.MockTransport(handler))


def _call(rest, name, args):
    from mcp import Client

    async def go():
        async with Client(mcp_server.build_server(rest)) as client:
            return await client.call_tool(name, args)
    return asyncio.run(go())


def test_mcp_get_counts_is_one_get_route():
    assert mcp_server.BY_NAME["get_counts"].path == "/v1/counts"
    seen = {}

    def handler(request):
        seen.update(path=request.url.path, params=dict(request.url.params), method=request.method)
        return httpx.Response(200, json={"counts": [], "note": "n"})
    res = _call(_rest_for_mcp(handler), "get_counts", {"symbols": ["XLE", "XLK"], "from_day": "2026-11-01", "to_day": "2026-11-20",
                                                         "as_of": "2026-11-20T00:00:00Z"})
    assert not res.is_error
    assert seen == {"path": "/v1/counts", "method": "GET", "params": {"symbols": "XLE,XLK", "from": "2026-11-01", "to": "2026-11-20",
                                                                      "as_of": "2026-11-20T00:00:00Z"}}
    seen.clear()
    _call(_rest_for_mcp(handler), "get_counts", {"symbols": "XLE,XLK", "from_day": "2026-11-01"})
    assert seen["params"] == {"symbols": "XLE,XLK", "from": "2026-11-01"}


def test_mcp_end_to_end_over_real_http(tmp_path, store):
    auth = tmp_path / "auth.db"
    a = AuthStore(auth, store.clock)
    tok = a.create("mcp", ["read:untrusted"], ttl="30d")[1]
    a.close()
    add(store, "XLE", "2026-11-19", 5)
    server = news_api.make_server(NewsContext(store, auth, store.clock))
    th = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    th.start()
    try:
        rest = mcp_server.RestClient(f"http://127.0.0.1:{server.server_address[1]}", tok)
        res = _call(rest, "get_counts", {"symbols": "XLE", "from_day": "2026-11-01"})
        assert not res.is_error and json.loads(res.content[0].text)["counts"][0]["count"] == 5
        bad = _call(rest, "get_counts", {"symbols": "ES=F", "from_day": "2026-11-01"})
        assert bad.is_error and "HTTP 422" in bad.content[0].text
    finally:
        server.shutdown()
        server.server_close()
        th.join(5)


def test_rest_and_cli_find_class_shares_under_their_stored_name(api, inst):
    s, get = api
    add(s, "BRK-B", "2026-11-19", 5)                                # stored canonical (EODHD uses BRK-B)
    for form in ("BRK.B", "brk-b", "BRK-B"):
        status, body = get(f"/v1/counts?from=2026-11-01&symbols={form}")
        assert status == 200 and [r["symbol"] for r in body["counts"]] == ["BRK-B"]


def test_counts_without_from_is_refused(api):
    status, body = api[1]("/v1/counts?symbols=XLE")[:2] if False else api[1]("/v1/counts?symbols=XLE")
    assert status == 422
