"""The PostgreSQL backend: layout, ordering, search parity with SQLite, single writer, tokens, migration both ways, CLI and
daemon on Postgres.

Needs NEWSFEEDER_TEST_PG_DSN (a local PostgreSQL); otherwise these tests skip with that reason. Each test uses its own
schema, dropped afterwards.
"""
import itertools
import json
import os
import threading
import urllib.request
from datetime import datetime, timedelta, timezone

import pytest

from conftest import needs_pg
from newsfeeder import cli as nf_cli
from newsfeeder import dbconfig, migrate
from newsfeeder.auth import AuthStore
from newsfeeder.clock import FakeClock, SystemClock
from newsfeeder.config import get_instance
from newsfeeder.errors import AuthError, ConfigError

pytestmark = [pytest.mark.unit, needs_pg]
_n = itertools.count()
T0 = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def pg(pg_dsn, pg_schema, monkeypatch):
    """An instance whose backend is Postgres via NEWSFEEDER_DB_URL, in a throwaway schema (named from the instance)."""
    import psycopg
    name = f"nft{os.getpid()}x{next(_n)}"
    monkeypatch.setenv("NEWSFEEDER_DB_URL", pg_dsn)
    inst = get_instance(name)
    yield inst
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {dbconfig.schema_name(name)} CASCADE")


def cli(inst, *argv, fetcher=None, clock=None):
    lines = []
    code = nf_cli.run(nf_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=clock or FakeClock(T0), fetcher=fetcher)
    return code, "\n".join(lines)


def add(s, n, pub=T0, **kw):
    return s.add_item(source=kw.pop("source", "s1"), url=kw.pop("url", f"https://x.com/{n}"), title=kw.pop("title", f"title {n}"),
                      body=kw.pop("body", f"body {n}"), published_at=pub, published_tz="UTC", fetched_at=T0)[0]


# ---- layout and ordering -----------------------------------------------------------------------------------------------
def test_text_keys_sort_bytewise_like_sqlite(make_store):
    """Whatever the database collation is, sources and symbols order as SQLite's binary comparison does."""
    syms = ["B-1", "BA", "B.1", "A_B", "AB", "a", "Z", "B1"]
    got = {}
    for kind in ("sqlite", "postgres"):
        s = make_store(kind)
        for i, sym in enumerate(syms):
            add(s, i, source=sym)
        got[kind] = list(s.source_counts())
    assert got["postgres"] == got["sqlite"] == sorted(syms)


def test_ticker_order_is_the_same_on_both_backends(make_store):
    """Review finding: a NULL ticker sorts first in SQLite and last in PostgreSQL unless the query says so."""
    out = {}
    for kind in ("sqlite", "postgres"):
        s = make_store(kind)
        i = add(s, 1)
        s.add_tickers(i, [(None, "watchlist_match", 0.5), ("ZZZ", "source_meta", 0.5), ("AAA", "reader", 0.5),
                          ("AAA", "source_meta", 0.5), ("BBB", "manual", 0.9)])
        out[kind] = s.get(i)["tickers"]
    assert out["postgres"] == out["sqlite"]


def test_null_safe_dedupe_and_tagging_on_postgres(make_store):
    s = make_store("postgres")
    a, c1 = s.add_item(source="s", url="https://x.com/1", title="t", body="", published_at=None, published_tz=None, fetched_at=T0)
    b, c2 = s.add_item(source="s", url="https://x.com/2", title="t", body="", published_at=None, published_tz=None, fetched_at=T0)
    assert (a == b, c1, c2) == (True, True, False)             # same title+source and no time: one item (NULL = NULL here)
    s.add_tickers(a, [(None, "watchlist_match", 0.0)])
    s.add_tickers(a, [(None, "watchlist_match", 0.0)])
    assert s.db.execute("SELECT COUNT(*) FROM item_tickers").fetchone()[0] == 1


# ---- the search layer: same API results and ordering on both backends -----------------------------------------------------
CORPUS = [
    ("Nvidia earnings beat", "record data center revenue", T0),
    ("Fed holds rates", "policy unchanged; Nvidia not mentioned", T0 - timedelta(minutes=1)),
    ("NVIDIA and AMD", "chips chips chips", T0 - timedelta(minutes=1)),          # same time as the one above: id breaks the tie
    ("foo_bar baz", "snake_case words and 2026-11 digits", T0 - timedelta(minutes=3)),
    ("Earnings: Q3", "revenue up 12% (year over year) -- 'quoted' \"text\"", None),
    ("Rates", "the quick brown fox", T0 - timedelta(minutes=5)),
]
QUERIES = ["nvidia", "NVIDIA earnings", "earnings", "revenue", "chips", "foo_bar", "foo bar", "bar foo", "snake_case", "2026",
           "12", "quoted", "the fox", "rev", "nvid", "zzz", "nvidia zzz", '" OR * NEAR( ', "foo-bar", "fed rates", "rates"]


def test_search_returns_the_same_items_in_the_same_order_on_both_backends(make_store):
    stores = {k: make_store(k, FakeClock(T0)) for k in ("sqlite", "postgres")}
    for s in stores.values():
        for n, (title, body, pub) in enumerate(CORPUS):
            add(s, n, pub, title=title, body=body)
    for q in QUERIES:
        for limit in (50, 1, 2):
            res = {k: s.search(q, limit) for k, s in stores.items()}
            assert res["postgres"] == res["sqlite"], (q, limit)
    assert [x["id"] for x in stores["postgres"].search("nvidia")] == [1, 3, 2]       # newest first, id breaks the tie
    assert stores["postgres"].search("nvidia", 2) == stores["postgres"].search("nvidia")[:2]


def test_search_uses_the_gin_index(make_store):
    s = make_store("postgres")
    for n in range(300):
        add(s, n, title=f"item {n}", body="filler text")
    add(s, 999, title="needle", body="x")
    s.db.execute("ANALYZE items")
    with s.db:
        s.db.execute("SET LOCAL enable_seqscan = off")
        plan = " ".join(r[0] for r in s.db.execute(
            "EXPLAIN SELECT i.* FROM items i WHERE i.fts @@ (phraseto_tsquery('simple', ?))", ("needle",)))
    assert "items_fts_gin" in plan


# ---- transactions, readonly, single writer --------------------------------------------------------------------------------
def test_a_failed_transaction_rolls_back_everything(make_store):
    s = make_store("postgres")
    with pytest.raises(Exception):
        with s.db:
            s.db.execute("INSERT INTO lists (name, description, created_at) VALUES ('a', '', 'x')")
            s.db.execute("INSERT INTO lists (name, description, created_at) VALUES ('a', '', 'x')")      # duplicate
    assert s.db.execute("SELECT COUNT(*) FROM lists").fetchone()[0] == 0


def test_reopening_is_idempotent_and_keeps_data(pg_dsn, pg_schema):
    from newsfeeder.pgstore import PostgresNewsStore
    a = PostgresNewsStore(pg_dsn, pg_schema, FakeClock(T0))
    i = add(a, 1)
    a.close()
    b = PostgresNewsStore(pg_dsn, pg_schema, FakeClock(T0))
    assert b.get(i)["title"] == "title 1"
    b.close()


def test_a_readonly_store_cannot_write(pg_dsn, pg_schema):
    from newsfeeder.pgstore import PostgresNewsStore
    PostgresNewsStore(pg_dsn, pg_schema, FakeClock(T0)).close()
    ro = PostgresNewsStore(pg_dsn, pg_schema, FakeClock(T0), readonly=True)
    try:
        assert ro.query()["items"] == []
        with pytest.raises(Exception, match="read-only"):
            add(ro, 1)
    finally:
        ro.close()


def test_a_second_writer_on_the_same_database_refuses_to_start(pg_dsn, pg_schema):
    from newsfeeder.pgstore import PostgresNewsStore
    a = PostgresNewsStore(pg_dsn, pg_schema, FakeClock(T0))
    a.acquire_writer_lock()
    b = PostgresNewsStore(pg_dsn, pg_schema, FakeClock(T0))             # a reader/CLI can still open it
    with pytest.raises(ConfigError, match="only one writer"):
        b.acquire_writer_lock()
    other = PostgresNewsStore(pg_dsn, pg_schema + "_o", FakeClock(T0))  # another schema is another lock
    other.acquire_writer_lock()
    other.db.execute(f"DROP SCHEMA {pg_schema}_o CASCADE")
    other.close()
    a.close()                                                           # released with the first writer
    b.acquire_writer_lock()
    b.close()


def test_crawl_once_refuses_while_another_crawler_holds_the_lock(pg):
    holder = dbconfig.open_store(pg, FakeClock(T0), writer=True)
    try:
        code, text = cli(pg, "crawl", "once")
        assert code == 1 and "only one writer" in text
        assert cli(pg, "status")[0] == 0                                # plain CLI use is not a writer
    finally:
        holder.close()


# ---- tokens live in the same Postgres ----------------------------------------------------------------------------------
def test_tokens_cli_uses_postgres_and_never_leaks_the_secret(pg, tmp_path):
    f = tmp_path / "t.token"
    code, text = cli(pg, "tokens", "create", "reader", "--ttl", "30d", "--file", str(f))
    token = f.read_text().strip()
    assert code == 0 and token not in text
    assert not pg.auth_db.exists()                                      # no SQLite token file on this backend
    store = dbconfig.open_store(pg, FakeClock(T0))
    try:
        auth = AuthStore(store.db, FakeClock(T0))
        assert auth.verify(token, "read:untrusted").name == "reader"
        with pytest.raises(AuthError):
            auth.verify(token[:-1] + ("0" if token[-1] != "0" else "1"))
        with pytest.raises(AuthError, match="active token named"):
            auth.create("reader", ttl="30d")                                       # the unique index, through IntegrityError
        dump = " ".join(str(v) for t in ("tokens", "audit") for r in store.db.execute(f"SELECT * FROM {t}") for v in r)
        assert token.split("_", 2)[2] not in dump
    finally:
        store.close()
    code, text = cli(pg, "tokens", "list")
    assert "reader" in text and token not in text


def test_connection_errors_do_not_contain_the_password():
    from newsfeeder.pgdb import PgDb
    dsn = "postgresql://u:hunter2pass@127.0.0.1:1/none?connect_timeout=2"
    with pytest.raises(ConfigError) as e:
        PgDb(dsn, "newsfeeder_x")
    assert "hunter2pass" not in str(e.value) and dsn not in str(e.value)


# ---- lists, tagging, export/import behave the same ---------------------------------------------------------------------------
def test_lists_export_import_and_news_filters_match_sqlite(make_store, tmp_path):
    from newsfeeder import lists
    out = {}
    for kind in ("sqlite", "postgres"):
        s = make_store(kind, FakeClock(T0))
        A = {"actor": "t", "reason": "t"}
        lists.create_list(s, "semis", "chips", **A)
        lists.add_members(s, "semis", lists.parse_symbols("nvda, AMD\n# c\nINTC"), **A)
        lists.remove_members(s, "semis", ["AMD"], **A)
        a, b, c = add(s, 1), add(s, 2, T0 - timedelta(minutes=1)), add(s, 3, T0 - timedelta(minutes=2))
        s.add_tickers(a, [("NVDA", "watchlist_match", 0.9)])
        s.add_tickers(b, [("AMD", "watchlist_match", 0.9)])
        s.add_tickers(c, [(None, "watchlist_match", 0.0)])
        out[kind] = {"export": lists.list_symbols(s, "semis"), "members": [(m["symbol"], m["removed_at"] is None) for m in lists.members(s, "semis", True)],
                     "list": [x["id"] for x in s.query(list_name="semis")["items"]],
                     "wide": [x["id"] for x in s.query(market_wide=True)["items"]],
                     "tick": [x["id"] for x in s.query(market_wide=False)["items"]],
                     "hist": [(h["subject"], h["new_value"]) for h in lists.history(s)]}
    assert out["postgres"] == out["sqlite"] and out["postgres"]["list"] == [1]


# ---- status, use, prepare ----------------------------------------------------------------------------------------------
def _dsn_file(dsn, inst):
    p = inst.home / "given.dsn"
    p.write_text(dsn)
    return str(p)


def test_db_status_and_use_with_a_live_server(pg, pg_dsn, monkeypatch):
    code, text = cli(pg, "db", "status")
    assert code == 0 and "backend: postgres (from NEWSFEEDER_DB_URL)" in text and "connection: ok, server" in text
    assert "password: not shown" in text and "rows: items 0" in text or "schema not created yet" in text
    monkeypatch.delenv("NEWSFEEDER_DB_URL")
    code, text = cli(pg, "db", "use", "postgres", "--dsn-file", _dsn_file(pg_dsn, pg))
    assert code == 0 and "connection: ok" in text and dbconfig.resolve(pg).source == "backend.json"
    assert cli(pg, "db", "test")[0] == 0
    code, text = cli(pg, "watch", "add", "NVDA")                         # now stored in Postgres, read back by the next command
    assert code == 0 and "NVDA" in cli(pg, "watch", "list")[1] and not pg.news_db.exists()


def test_prepare_creates_a_missing_database_only_when_asked(pg, pg_dsn, monkeypatch):
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
    newdb = f"nftdb{os.getpid()}"
    base = conninfo_to_dict(pg_dsn)
    dsn = " ".join(f"{k}={v}" for k, v in {**base, "dbname": newdb}.items())
    monkeypatch.setenv("NEWSFEEDER_DB_URL", dsn)
    assert cli(pg, "db", "prepare")[0] == 2                              # nothing requested: nothing done
    try:
        code, text = cli(pg, "db", "prepare", "--create-database")
        assert code == 0 and "created" in text
        assert "exists" in cli(pg, "db", "prepare", "--create-database")[1]
    finally:
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            c.execute(f"DROP DATABASE IF EXISTS {newdb}")


# ---- migration both ways -----------------------------------------------------------------------------------------------
def _fill(inst):
    """A sqlite instance with a bit of everything."""
    from newsfeeder import lists, settings
    clock = FakeClock(T0)
    s = dbconfig.open_store(inst, clock, backend=dbconfig.backend_for(inst, "sqlite"))
    A = {"actor": "t", "reason": "t"}
    for n, (title, body, pub) in enumerate(CORPUS):
        i = add(s, n, pub, title=title, body=body)
        s.add_tickers(i, [("NVDA", "watchlist_match", 0.9), (None, "source_meta", 0.1)] if n % 2 == 0 else [(None, "watchlist_match", 0.0)])
    s.set_setting(settings.WATCH_KEY, ["NVDA"], **A)
    s.set_setting(settings.CONTACT_KEY, "me@corp.com", **A)
    s.record_source_health("rss", False, "down", T0)
    lists.create_list(s, "mine", "d", **A)
    lists.add_members(s, "mine", ["AAA", "BBB"], **A)
    lists.remove_members(s, "mine", ["BBB"], **A)
    auth = AuthStore(inst.auth_db, clock)
    _, token = auth.create("reader", ttl="30d")
    auth.verify(token, "read:untrusted")
    auth.close()
    s.close()
    return token


def _dump(inst, kind):
    clock = FakeClock(T0)
    s = dbconfig.open_store(inst, clock, backend=dbconfig.backend_for(inst, kind), readonly=True)
    a = AuthStore(dbconfig.auth_target(inst, s), clock)
    try:
        out = {t: [r for batch in s.stream_rows(t, cols, order) for r in batch] for t, (cols, order) in migrate.NEWS.items()}
        out.update({t: list(map(tuple, a._db.execute(f"SELECT {', '.join(c)} FROM {t} ORDER BY {o}"))) for t, (c, o) in migrate.AUTH.items()})
        return out
    finally:
        a.close()
        s.close()


def test_migrate_sqlite_to_postgres_and_back_is_exact_and_leaves_the_source_alone(pg):
    token = _fill(pg)
    before = _dump(pg, "sqlite")
    sqlite_bytes = pg.news_db.read_bytes()
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 0, text
    assert "items: 6 rows copied, count verified" in text and "item_tickers:" in text and token not in text
    assert _dump(pg, "postgres") == before                                 # every table, every row, in order
    assert pg.news_db.read_bytes() == sqlite_bytes                         # the source is untouched
    # the copy answers like the original, including search, paging, filters and a still-valid token
    sq = dbconfig.open_store(pg, FakeClock(T0), backend=dbconfig.backend_for(pg, "sqlite"))
    px = dbconfig.open_store(pg, FakeClock(T0))
    for q in QUERIES:
        assert px.search(q) == sq.search(q), q
    assert px.query(limit=3) == sq.query(limit=3) and px.query(ticker="NVDA") == sq.query(ticker="NVDA")
    assert px.source_health() == sq.source_health() and px.get_setting("news_watchlist") == ["NVDA"]
    assert AuthStore(px.db, FakeClock(T0)).verify(token, "read:untrusted").name == "reader"
    # identity counters continue after the copied ids
    assert add(px, 99, title="after") == len(CORPUS) + 1
    px.set_setting("x", 1, actor="t", reason="t")
    assert px.db.execute("SELECT MAX(id) FROM settings_history").fetchone()[0] == len(before["settings_history"]) + 1
    sq.close()
    px.close()
    # a non-empty target is refused, with nothing changed
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 1 and "not empty" in text and "--replace-target" in text
    # and back, replacing the (older) sqlite content; the FTS5 index is rebuilt from the copied items
    code, text = cli(pg, "db", "migrate", "--from", "postgres", "--to", "sqlite")
    assert code == 1 and "not empty" in text
    code, text = cli(pg, "db", "migrate", "--from", "postgres", "--to", "sqlite", "--replace-target")
    assert code == 0, text
    mid = _dump(pg, "postgres")
    assert _dump(pg, "sqlite") == mid
    sq = dbconfig.open_store(pg, FakeClock(T0), backend=dbconfig.backend_for(pg, "sqlite"))
    px = dbconfig.open_store(pg, FakeClock(T0))
    try:
        assert [x["id"] for x in sq.search("after")] == [len(CORPUS) + 1]
        for q in QUERIES:
            assert sq.search(q) == px.search(q), q
        assert sq.db.execute("SELECT COUNT(*) FROM items_fts").fetchone()[0] == sq.table_count("items")
    finally:
        sq.close()
        px.close()


def test_migrate_verification_failure_writes_nothing(pg, monkeypatch):
    _fill(pg)
    from newsfeeder.pgstore import PostgresNewsStore
    real = PostgresNewsStore.table_count
    monkeypatch.setattr(PostgresNewsStore, "table_count", lambda self, t: real(self, t) + (1 if t == "lists" and real(self, "items") else 0))
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres", "--replace-target")
    assert code == 1 and "verification failed" in text and "lists" in text
    monkeypatch.undo()
    monkeypatch.setenv("NEWSFEEDER_DB_URL", os.environ["NEWSFEEDER_TEST_PG_DSN"])
    px = dbconfig.open_store(pg, FakeClock(T0))
    try:
        assert px.table_count("items") == 0 and px.table_count("item_tickers") == 0       # rolled back
    finally:
        px.close()


def test_migrate_refuses_while_the_daemon_runs(pg):
    _fill(pg)
    pg.run_dir.mkdir(parents=True)
    pg.pidfile.write_text(str(os.getpid()))                               # this process "is" the daemon
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 1 and "stop it first" in text


def test_migrate_without_a_source_database_says_so(pg):
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 1 and "nothing to copy" in text


# ---- the daemon on Postgres --------------------------------------------------------------------------------------------
def test_daemon_serves_news_and_search_from_postgres_and_a_second_daemon_refuses(pg, tmp_path):
    from test_daemon import Fetcher, Running
    f = tmp_path / "t.token"
    assert cli(pg, "tokens", "create", "reader", "--ttl", "30d", "--file", str(f), clock=SystemClock())[0] == 0
    token = f.read_text().strip()
    store = dbconfig.open_store(pg, SystemClock())
    now = datetime.now(timezone.utc)
    i = add(store, 1, now, title="Nvidia earnings", body="record revenue")
    store.add_tickers(i, [("NVDA", "watchlist_match", 0.9)])
    store.close()

    def get(d, path):
        req = urllib.request.Request(f"http://127.0.0.1:{d.port}{path}", headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read())

    with Running(pg, Fetcher()) as d:
        status, body = get(d, "/v1/news?window=1d")
        assert status == 200 and [x["title"] for x in body["items"]] == ["Nvidia earnings"]
        assert [x["id"] for x in get(d, "/v1/news/search?q=REVENUE")[1]["items"]] == [i]
        assert get(d, "/v1/tickers/NVDA/news")[1]["items"][0]["id"] == i
        lines = []
        from newsfeeder import daemon
        code = daemon.run(pg, lines.append, port=0, fetcher=Fetcher(), stop=threading.Event(), handle_signals=False)
        assert code == 1 and any("only one writer" in x for x in lines)
        assert not pg.auth_db.exists()


# ---- search parity on messy real-world text (numbers, hosts, e-mails, accents) ------------------------------------------
MESSY = ["Stocks up 3.5% today", "S&P 500 gains", "visit http://x.com/a_b?c=1 now", "mail bob@example.com ok", "version v1.2.3 released",
         "Café résumé naïve Ünïcode", "state-of-the-art chips", "AT&T results", "ticker BRK.B rallies", "price $1,234.56 high",
         "file /usr/local/bin ok", "2026-11-03 date", "1e5 notation", "C++ and C# langs", "Fed’s ‘pivot’ — “hawkish”…done", "word_with_under score"]
MESSY_QUERIES = ["3", "5", "3.5", "500", "x.com", "com", "a_b", "bob", "example", "1", "2", "3 v1", "cafe", "café", "resume", "naive", "art",
                 "state", "brk", "b", "1234", "56", "usr", "local", "03", "11", "1e5", "c", "unicode", "UNICODE", "http", "p", "s", "at",
                 "pivot", "hawkish", "done", "under score", "_", "foo _", "a-b"]


def test_search_tokenises_numbers_hosts_and_accents_like_sqlite(make_store):
    stores = {k: make_store(k, FakeClock(T0)) for k in ("sqlite", "postgres")}
    for s in stores.values():
        for n, t in enumerate(MESSY):
            add(s, n, T0, title=t, body="")
    bad = [(q, [x["id"] for x in stores["sqlite"].search(q)], [x["id"] for x in stores["postgres"].search(q)]) for q in MESSY_QUERIES
           if stores["sqlite"].search(q) != stores["postgres"].search(q)]
    assert not bad


def test_migrate_to_postgres_is_all_or_nothing_across_news_and_tokens(pg, monkeypatch):
    """News and token tables share one Postgres database: a failure while copying tokens must not leave the news behind."""
    _fill(pg)

    def boom(self, table, columns, rows):
        raise ConfigError("simulated failure while copying tokens")
    monkeypatch.setattr(migrate._AuthIO, "import_rows", boom)
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 1 and "simulated" in text
    monkeypatch.undo()
    monkeypatch.setenv("NEWSFEEDER_DB_URL", os.environ["NEWSFEEDER_TEST_PG_DSN"])
    px = dbconfig.open_store(pg, FakeClock(T0))
    try:
        assert px.table_count("items") == 0 and px.table_count("settings") == 0
    finally:
        px.close()


def test_a_restarted_server_does_not_break_the_next_calls(make_store, pg_dsn):
    """The daemon outlives server restarts: pooled connections that the server closed are replaced, not handed out."""
    import psycopg
    s = make_store("postgres", FakeClock(T0))
    add(s, 1)
    assert s.source_counts() == {"s1": 1}
    with psycopg.connect(pg_dsn, autocommit=True) as c:             # what a server restart does to idle connections
        c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                  "WHERE application_name='newsfeeder' AND pid <> pg_backend_pid() AND datname = current_database()")
    import time
    time.sleep(0.3)
    assert s.source_counts() == {"s1": 1}
    assert add(s, 2) and s.source_counts() == {"s1": 2}


# ---- hardening: lost writer lock, pool timeouts -------------------------------------------------------------------------
def test_losing_the_writer_lock_connection_is_detected(pg_dsn, pg_schema):
    import psycopg
    from newsfeeder.pgstore import PostgresNewsStore
    s = PostgresNewsStore(pg_dsn, pg_schema, FakeClock(T0))
    s.acquire_writer_lock()
    s.check_writer_lock()                                                # healthy: silent
    with psycopg.connect(pg_dsn, autocommit=True) as c:                  # the server drops the lock's session
        c.execute("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND pid <> pg_backend_pid() "
                  "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
    with pytest.raises(ConfigError, match="lost the writer lock"):
        s.check_writer_lock()
    s.close()


def test_the_daemon_exits_with_an_error_when_it_loses_the_writer_lock(pg):
    import psycopg
    from test_daemon import Fetcher, Running
    with Running(pg, Fetcher()) as d:
        with psycopg.connect(os.environ["NEWSFEEDER_TEST_PG_DSN"], autocommit=True) as c:
            c.execute("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND pid <> pg_backend_pid() "
                  "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
        d.thread.join(10)
        assert not d.thread.is_alive()
    assert d.code == 1 and any("lost the writer lock" in x for x in d.lines)


def test_a_pool_timeout_is_a_clean_error_not_a_traceback(pg, monkeypatch):
    import psycopg_pool
    from newsfeeder.pgdb import PgDb

    def boom(self, sql, params=()):
        raise psycopg_pool.PoolTimeout("couldn't get a connection after 30.00 sec")
    monkeypatch.setattr(PgDb, "execute", boom)
    code, text = cli(pg, "status")
    assert code == 1 and text.startswith("error:") and "Traceback" not in text


def test_pgdb_turns_an_exhausted_pool_into_a_config_error(pg_dsn, pg_schema):
    from newsfeeder.pgdb import PgDb
    db = PgDb(pg_dsn, pg_schema, pool_max=1, pool_timeout=0.3)
    try:
        with db:                                                         # holds the only connection
            t = []
            th = threading.Thread(target=lambda: t.append(_try(db)))
            th.start()
            th.join(5)
        assert isinstance(t[0], ConfigError) and "pool" in str(t[0])
    finally:
        db.close()


def _try(db):
    try:
        db.execute("SELECT 1")
    except Exception as e:
        return e
