"""News store: `news.db` (SQLite, WAL, FTS5), the feeder's own file (docs/feeds.md).

`NewsStore` is the SQLite backend (the default); `pgstore.PostgresNewsStore` subclasses it for the optional PostgreSQL
backend and swaps only what differs (connection, insert-with-id, NULL-safe equality, the search layer). `dbconfig.open_store`
picks one. Both keep the same tables and return the same results in the same order.

Holds every crawled item with times, source, link and tickers. All times are UTC, stored as fixed-width ISO strings
so text order is time order. Outside text (title, body) is data: it is stored and returned verbatim and never
interpreted here. Window cut-offs use `published_at`, falling back to `fetched_at` when the source gave no time;
such items carry `time_estimated: true`. `since` and `until` are both inclusive. Retention/archival is not in step 1:
`archive_before` is only the hook.
"""
import hashlib
import json
import re
import sqlite3
import threading
from pathlib import Path
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from newsfeeder import settings, sink
from newsfeeder.clock import Clock, SystemClock
from newsfeeder.errors import ConfigError

SCHEMA = """
CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL, url TEXT NOT NULL UNIQUE, title TEXT NOT NULL, body TEXT NOT NULL DEFAULT '',
    published_at TEXT, published_tz TEXT, fetched_at TEXT NOT NULL,
    sort_at TEXT NOT NULL,                       -- COALESCE(published_at, fetched_at), the window/cursor key
    raw_hash TEXT NOT NULL, lang TEXT, status TEXT NOT NULL DEFAULT 'new',
    provider_meta TEXT      -- nullable JSON: a vendor's own tags and scores (vendor inputs, never facts); NULL for crawled items
);
CREATE TABLE IF NOT EXISTS item_tickers (
    item_id INTEGER NOT NULL REFERENCES items(id), ticker TEXT, method TEXT NOT NULL, confidence REAL NOT NULL,
    UNIQUE (item_id, ticker, method)
);
-- Kept empty and unused: the trading system's snapshot check requires this table of the original layout. Scoring and
-- extraction of facts belong to the analyst, not to this feeder.
CREATE TABLE IF NOT EXISTS facts (
    item_id INTEGER NOT NULL REFERENCES items(id), event_type TEXT, sentiment REAL, summary TEXT,
    model TEXT, created_at TEXT, reader_version TEXT
);
-- The user's choices (sources, intervals, domain allow-list, company names, SEC contact) live in news.db, so the
-- feeder runs without any other database; every change is a history row.
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS settings_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, actor TEXT NOT NULL, reason TEXT NOT NULL,
    key TEXT NOT NULL, old_value TEXT, new_value TEXT NOT NULL
);
-- Ticker lists (the user's named groups of watched symbols; managed at the CLI only, see lists.py). Members are
-- soft-removed (removed_at) so history is kept; nothing here ever deletes news.
CREATE TABLE IF NOT EXISTS lists (
    name TEXT PRIMARY KEY, description TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS list_members (
    id INTEGER PRIMARY KEY AUTOINCREMENT, list TEXT NOT NULL, symbol TEXT NOT NULL,
    added_at TEXT NOT NULL, removed_at TEXT
);
CREATE TABLE IF NOT EXISTS lists_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, actor TEXT NOT NULL, reason TEXT NOT NULL,
    subject TEXT NOT NULL, old_value TEXT, new_value TEXT
);
CREATE INDEX IF NOT EXISTS list_members_list ON list_members (list, removed_at);
CREATE INDEX IF NOT EXISTS list_members_symbol ON list_members (symbol, removed_at);
CREATE VIRTUAL TABLE IF NOT EXISTS items_fts USING fts5(title, body);
CREATE TABLE IF NOT EXISTS source_health (
    source TEXT PRIMARY KEY, ok INTEGER NOT NULL, detail TEXT, at TEXT NOT NULL,
    last_ok_at TEXT, consecutive_failures INTEGER NOT NULL DEFAULT 0
);
-- Facts waiting to be delivered to the event sink (sink.py). Written in the transaction of the item they describe.
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, subject TEXT NOT NULL, ref TEXT NOT NULL,
    event_time TEXT NOT NULL, payload TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE (kind, subject, ref)
);
CREATE TABLE IF NOT EXISTS outbox_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
-- One row per `newsfeeder lookup SYMBOL` (append-only): what an explicit one-time retrieval fetched and cost. It is a log, not a
-- subscription: nothing here is read by the crawler.
CREATE TABLE IF NOT EXISTS adhoc_lookups (
    id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, looked_up_at TEXT NOT NULL, provider TEXT NOT NULL,
    items_fetched INTEGER NOT NULL, items_new INTEGER NOT NULL, requests INTEGER NOT NULL
);
-- Daily vendor mention counts (counts.py), APPEND-ONLY: one row per version seen of a (symbol, day); a new row only when the count
-- or the vendor's model score differs from the latest stored version. `vendor_norm` is the vendor's model output, never a fact.
-- `retro` = backfilled (the vendor may have computed it with hindsight); `suspect_outage` = every requested ticker had 0 that day.
CREATE TABLE IF NOT EXISTS news_counts (
    id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, day TEXT NOT NULL, count INTEGER NOT NULL, vendor_norm REAL,
    source TEXT NOT NULL, ingest_time TEXT NOT NULL, retro INTEGER NOT NULL DEFAULT 0, suspect_outage INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS news_counts_key ON news_counts (symbol, day, id);
CREATE INDEX IF NOT EXISTS items_published ON items (published_at);
CREATE INDEX IF NOT EXISTS items_sort ON items (sort_at, id);
CREATE INDEX IF NOT EXISTS items_fetched ON items (fetched_at, id);
CREATE INDEX IF NOT EXISTS items_source_time ON items (source, published_at);
CREATE INDEX IF NOT EXISTS items_title_source ON items (title, source, published_at);
CREATE INDEX IF NOT EXISTS item_tickers_ticker ON item_tickers (ticker, item_id);
"""
TABLES = ("items", "item_tickers", "settings", "settings_history", "lists", "list_members", "lists_history", "source_health", "outbox", "outbox_state", "adhoc_lookups", "news_counts")
METHODS = ("source_meta", "watchlist_match", "reader", "manual", "provider_symbols", "provider_symbols_secondary")
WINDOWS = {"1m": timedelta(minutes=1), "1h": timedelta(hours=1), "1d": timedelta(days=1),
           "1w": timedelta(weeks=1), "1mo": timedelta(days=30), "1y": timedelta(days=365)}
_CTRL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
_TRACKING = re.compile(r"^(utm_.*|fbclid|gclid|mc_cid|mc_eid|ref|ref_src|cmpid|ncid)$", re.IGNORECASE)
_DEFAULT_PORT = {"http": 80, "https": 443}
TITLE_MAX = 500
BODY_MAX = 20000


def fmt_time(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("naive datetime: times must be timezone-aware")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_time(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def _input_time(value) -> str:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return fmt_time(value)


def normalise_url(url: str) -> str:
    """Canonical form for dedupe: lower-case scheme and host, no fragment, no default port, tracking parameters
    removed, query sorted, trailing slash dropped (except the root)."""
    parts = urlsplit((url or "").strip())
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    if parts.port and parts.port != _DEFAULT_PORT.get(scheme):
        host = f"{host}:{parts.port}"
    path = parts.path or "/"
    if len(path) > 1:
        path = path.rstrip("/") or "/"
    query = urlencode(sorted((k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if not _TRACKING.match(k)))
    return urlunsplit((scheme, host, path, query, ""))


def _parse_any(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def _clean(text, limit):
    return _CTRL.sub(" ", text or "")[:limit]


def search_words(q: str) -> list[str]:
    """The words of a search text (letters, digits, underscore). User text is never search syntax, on either backend."""
    return re.findall(r"\w+", q or "")


def _fts_query(q: str) -> str:
    """Each word as a quoted FTS5 term, so user text can never be FTS syntax."""
    return " ".join(f'"{w}"' for w in search_words(q))


def _table(name: str) -> str:
    if name not in TABLES:
        raise ValueError(f"unknown table {name!r}")
    return name


class NewsStore:
    """The SQLite backend (the default)."""
    kind = "sqlite"
    _IS = "IS"                      # NULL-safe equality (Postgres: IS NOT DISTINCT FROM)

    def __init__(self, path, clock: Clock | None = None, *, readonly: bool = False):
        """`readonly=True` (the migration source): the file must exist; nothing is created, switched or written."""
        self.clock = clock or SystemClock()
        self._lock = threading.RLock()
        if readonly:
            if not Path(path).exists():
                raise ConfigError(f"no SQLite database at {path}")
            self.db = sqlite3.connect(f"{Path(path).absolute().as_uri()}?mode=ro", uri=True, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
            return
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)
        self._upgrade()

    def _upgrade(self) -> None:
        """An older file gains what a newer version added (the tables above are CREATE IF NOT EXISTS; a column needs ALTER)."""
        if "provider_meta" not in {r[1] for r in self.db.execute("PRAGMA table_info(items)")}:
            self.db.execute("ALTER TABLE items ADD COLUMN provider_meta TEXT")
            self.db.commit()

    def close(self) -> None:
        with self._lock:
            self.db.close()

    def acquire_writer_lock(self) -> None:
        """One crawler per store. SQLite relies on the daemon's pidfile; Postgres takes an advisory lock (pgstore.py)."""

    def check_writer_lock(self) -> None:
        """Raises ConfigError when a held writer lock was lost (Postgres only; SQLite has none)."""

    # whole-table export/import, for `newsfeeder db migrate` (migrate.py) ------------------------------------
    def _table_columns(self, table: str) -> set:
        return {r[1] for r in self.db.execute(f"PRAGMA table_info({_table(table)})")}

    def table_count(self, table: str) -> int:
        if not self._table_columns(table):          # a table a read-only old file never had (opened without upgrade)
            return 0
        return self.db.execute(f"SELECT COUNT(*) FROM {_table(table)}").fetchone()[0]

    def stream_rows(self, table: str, columns, order: str, size: int = 5000):
        """Rows of `table` (tuples of `columns`) in `order`, in batches, without holding the table in memory."""
        have = self._table_columns(table)
        if not have:
            return
        cols = ", ".join(c if c in have else f"NULL AS {c}" for c in columns)     # a column an old file lacks reads as NULL
        cur = self.db.execute(f"SELECT {cols} FROM {_table(table)} ORDER BY {order}")
        while batch := cur.fetchmany(size):
            yield [tuple(r) for r in batch]

    def import_rows(self, table: str, columns, rows) -> None:
        self.db.executemany(f"INSERT INTO {_table(table)} ({', '.join(columns)}) VALUES ({','.join('?' * len(columns))})", rows)

    def clear_table(self, table: str) -> None:
        self.db.execute(f"DELETE FROM {_table(table)}")
        if table == "items":
            self.db.execute("DELETE FROM items_fts")

    def finish_import(self, tables) -> None:
        """Called once after an import: SQLite rebuilds its FTS5 index from the copied items (Postgres re-seats counters)."""
        if "items" in tables:
            self.db.execute("DELETE FROM items_fts")
            self.db.execute("INSERT INTO items_fts (rowid, title, body) SELECT id, title, body FROM items")

    normalise_url = staticmethod(normalise_url)

    # writes -------------------------------------------------------------------------------------------------
    def add_item(self, *, source, url, title, body, published_at, published_tz, fetched_at, lang=None,
                 tags=None, filing=None, provider_meta=None) -> tuple[int, bool]:
        """Store one item; (id, created). A repeat of a normalised URL, or of title+source+published time, returns
        the existing id with created False. `tags` ([(ticker, method, confidence)]) are stored in the same transaction as the
        item; with an event sink configured the item's facts join that transaction too (`filing`: {accession, form}).
        `provider_meta` (a dict, or None) is a vendor's own tags and scores, stored as JSON text next to the item."""
        nurl = normalise_url(url)
        title, body = _clean(title, TITLE_MAX).strip(), _clean(body, BODY_MAX)
        pub = _input_time(published_at) if published_at is not None else None
        fetched = _input_time(fetched_at)
        with self._lock:
            cols = "id, source, url, published_at, fetched_at"
            row = self.db.execute(f"SELECT {cols} FROM items WHERE url=?", (nurl,)).fetchone()
            if row is None:
                row = self.db.execute(
                    f"SELECT {cols} FROM items WHERE title=? AND source=? AND published_at {self._IS} ?", (title, source, pub)).fetchone()
            if row is not None:
                if tags:
                    with self.db:     # same article seen under another ticker: merge its tags and queue facts for new subjects only
                        self._merge_duplicate(row, tags, filing)
                return row["id"], False
            raw_hash = hashlib.sha256(f"{title}\n{body}".encode()).hexdigest()
            with self.db:
                item_id = self._insert_item((source, nurl, title, body, pub, published_tz, fetched, pub or fetched, raw_hash, lang,
                                         json.dumps(provider_meta, sort_keys=True) if provider_meta else None))
                if tags is not None:
                    self._tag_rows(item_id, self._norm_tags(item_id, tags))
                if self.sink_config() is not None:
                    strong = [t for t in (tags or []) if t[2] >= 0.5]       # hint tickers (provider secondary, 0.3) are stored but never published as facts
                    self._enqueue(sink.item_facts(item_id, source, nurl, _parse_any(pub or fetched), pub is None, strong, filing))
            return item_id, True

    def _merge_duplicate(self, row, tags, filing) -> None:
        """Inside the caller's transaction: add `tags` to an existing item (a repeat of (ticker, method) is ignored) and, with a
        sink set, queue facts only for tickers the item did not have before, so a re-crawl queues nothing."""
        item_id = row["id"]
        before = {r[0] for r in self.db.execute("SELECT ticker FROM item_tickers WHERE item_id=? AND ticker IS NOT NULL", (item_id,)).fetchall()}
        self._tag_rows(item_id, self._norm_tags(item_id, tags))
        if self.sink_config() is None:
            return
        new = [t for t in sink.subjects_of(tags) if t and t not in before]
        if new:
            when = _parse_any(row["published_at"] or row["fetched_at"])
            self._enqueue(sink.item_facts(item_id, row["source"], row["url"], when, row["published_at"] is None,
                                          [(t, "merge", 1.0) for t in new], filing))

    def _insert_item(self, values) -> int:
        """Insert one item row (and, on SQLite, its FTS5 row); returns the new id. Runs inside the caller's transaction."""
        cur = self.db.execute(
            "INSERT INTO items (source, url, title, body, published_at, published_tz, fetched_at, sort_at, raw_hash, lang, provider_meta)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?)", values)
        item_id = cur.lastrowid
        self.db.execute("INSERT INTO items_fts (rowid, title, body) VALUES (?,?,?)", (item_id, values[2], values[3]))
        return item_id

    def _norm_tags(self, item_id, tags):
        rows = []
        for ticker, method, confidence in tags:
            if method not in METHODS:
                raise ValueError(f"unknown tag method {method!r}")
            rows.append((item_id, ticker.upper() if ticker else None, method, float(confidence)))
        return rows

    def _tag_rows(self, item_id, rows):
        """Insert tag rows (inside the caller's transaction); a repeat of the same (ticker, method) is ignored."""
        for r in rows:
            exists = self.db.execute(f"SELECT 1 FROM item_tickers WHERE item_id=? AND ticker {self._IS} ? AND method=?",
                                     r[:3]).fetchone()
            if not exists:
                self.db.execute("INSERT INTO item_tickers (item_id, ticker, method, confidence) VALUES (?,?,?,?)", r)
        self.db.execute("UPDATE items SET status='tagged' WHERE id=? AND status='new'", (item_id,))

    def add_tickers(self, item_id: int, tags) -> None:
        """tags: [(ticker or None, method, confidence)]. A repeat of the same (ticker, method) is ignored."""
        rows = self._norm_tags(item_id, tags)
        with self._lock, self.db:
            self._tag_rows(item_id, rows)

    # event sink: the outbox (sink.py) -------------------------------------------------------------------------
    def sink_config(self):
        """{url, token_file} when a sink is set, else None (the default: nothing is queued)."""
        url, tf = self.get_setting(sink.URL_KEY), self.get_setting(sink.TOKEN_FILE_KEY)
        return {"url": url, "token_file": tf} if url and tf else None

    def _state(self, key, default=0):
        r = self.db.execute("SELECT value FROM outbox_state WHERE key=?", (key,)).fetchone()
        return json.loads(r["value"]) if r else default

    def _set_state(self, key, value):
        self.db.execute("INSERT INTO outbox_state (key, value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (key, json.dumps(value)))

    def _bump(self, key, n=1):
        """Atomic increment: one statement, so no reader-modify-writer race on either backend (values are JSON integers)."""
        self.db.execute("INSERT INTO outbox_state (key, value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET "
                        "value = CAST(CAST(outbox_state.value AS INTEGER) + ? AS TEXT)", (key, json.dumps(int(n)), int(n)))

    def _enqueue(self, facts) -> None:
        """Queue facts inside the caller's transaction. At the cap a fact is dropped (the newest, never an older one) and
        counted in `dropped`; a repeat of a queued fact is ignored."""
        stamp = fmt_time(self.clock.now())
        for f in facts:
            if self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] >= sink.OUTBOX_CAP:
                self._bump("dropped")
                continue
            self.db.execute("INSERT INTO outbox (kind, subject, ref, event_time, payload, created_at) VALUES (?,?,?,?,?,?) "
                            "ON CONFLICT (kind, subject, ref) DO NOTHING",
                            (f["kind"], f["subject"], f["ref"], f["event_time"], json.dumps(f["payload"], sort_keys=True), stamp))

    def outbox_batch(self, limit=sink.BATCH):
        """[(id, fact)] oldest first."""
        with self._lock:
            rows = self.db.execute("SELECT * FROM outbox ORDER BY id LIMIT ?", (int(limit),)).fetchall()
        return [(r["id"], {"kind": r["kind"], "subject": r["subject"], "ref": r["ref"], "event_time": r["event_time"],
                           "payload": json.loads(r["payload"])}) for r in rows]

    def _delete_ids(self, ids):
        for i in ids:
            self.db.execute("DELETE FROM outbox WHERE id=?", (i,))

    def outbox_done(self, ids) -> None:
        with self._lock, self.db:
            self._delete_ids(ids)
            self._bump("delivered", len(ids))
            self._set_state("last_ok_at", fmt_time(self.clock.now()))
            if not str(self._state("last_error", "")).startswith("refused_"):
                self._set_state("last_error", "")           # a transport error heals; a refusal stays visible

    def outbox_reject(self, ids, status) -> None:
        """The receiver refused these facts themselves: dropped and counted, with the status code only."""
        with self._lock, self.db:
            self._delete_ids(ids)
            self._bump("rejected", len(ids))
            self._set_state("last_error", f"refused_{int(status)}")

    def outbox_note_error(self, code) -> None:
        with self._lock, self.db:
            self._set_state("last_error", str(code)[:40])

    def outbox_clear(self) -> int:
        with self._lock, self.db:
            n = self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
            self.db.execute("DELETE FROM outbox")
            return n

    def outbox_status(self) -> dict:
        with self._lock:
            pending, oldest = self.db.execute("SELECT COUNT(*), MIN(created_at) FROM outbox").fetchone()
            return {"pending": pending, "oldest": oldest, "cap": sink.OUTBOX_CAP, "dropped": self._state("dropped"),
                    "rejected": self._state("rejected"), "delivered": self._state("delivered"),
                    "last_ok_at": self._state("last_ok_at", None) or None, "last_error": self._state("last_error", "") or None}

    def archive_before(self, cutoff: datetime):
        """Retention hook (user politics, not built in step 1): archive to Parquet then delete older items."""
        raise NotImplementedError("archival is a later step")

    # reads --------------------------------------------------------------------------------------------------
    def _tickers(self, item_id):
        rows = self.db.execute("SELECT ticker, method, confidence FROM item_tickers WHERE item_id=? "
                               "ORDER BY confidence DESC, (ticker IS NOT NULL), ticker, method",
                               (item_id,)).fetchall()
        return [{"ticker": r["ticker"], "method": r["method"], "confidence": r["confidence"]} for r in rows]

    def _item(self, r) -> dict:
        return {"id": r["id"], "source": r["source"], "url": r["url"], "title": r["title"], "body": r["body"],
                "published_at": r["published_at"], "published_tz": r["published_tz"], "fetched_at": r["fetched_at"],
                "lang": r["lang"], "status": r["status"], "time_estimated": r["published_at"] is None,
                "tickers": self._tickers(r["id"]),
                "provider_meta": json.loads(r["provider_meta"]) if "provider_meta" in r.keys() and r["provider_meta"] else None}

    def get(self, item_id: int) -> dict | None:
        with self._lock:
            r = self.db.execute("SELECT * FROM items WHERE id=?", (item_id,)).fetchone()
            return self._item(r) if r else None

    def query(self, *, since=None, until=None, window=None, ticker=None, source=None, limit=50, before=None,
              list_name=None, market_wide=None, fetched_since=None, fetched_until=None, after_id=None) -> dict:
        """`list_name`: items tagged with a current member of that list (`default` = the legacy watchlist).
        `market_wide` True: only items with no ticker tag; False: only items with at least one ticker.
        `fetched_since` (>=) / `fetched_until` (<=): when the item was stored, not when it was published.
        `after_id`: keyset cursor for ingest readers: items with a larger id, oldest first (result has `next_after_id`);
        exclusive with `before`."""
        if after_id is not None and before:
            raise ValueError("after_id and before are exclusive")
        if after_id is not None and (isinstance(after_id, bool) or not isinstance(after_id, int) or after_id < 0):
            raise ValueError("after_id must be a non-negative integer")
        if window is not None and since is not None:
            raise ValueError("since and window are exclusive")
        if window is not None:
            if window not in WINDOWS:
                raise ValueError(f"unknown window {window!r}; use one of {', '.join(WINDOWS)}")
            since = self.clock.now() - WINDOWS[window]
        limit = max(1, min(int(limit), 500))
        where, args = [], []
        if since is not None:
            where.append("i.sort_at >= ?"); args.append(_input_time(since))
        if until is not None:
            where.append("i.sort_at <= ?"); args.append(_input_time(until))
        if fetched_since is not None:
            where.append("i.fetched_at >= ?"); args.append(_input_time(fetched_since))
        if fetched_until is not None:
            where.append("i.fetched_at <= ?"); args.append(_input_time(fetched_until))
        if after_id is not None:
            where.append("i.id > ?"); args.append(after_id)
        if source:
            where.append("i.source = ?"); args.append(source)
        if ticker:
            where.append("i.id IN (SELECT item_id FROM item_tickers WHERE ticker = ?)"); args.append(ticker.upper())
        if list_name:
            if list_name == "default":
                syms = settings.stored_watch(self)
                marks = ",".join("?" * len(syms)) or "NULL"
                where.append(f"i.id IN (SELECT item_id FROM item_tickers WHERE ticker IN ({marks}))"); args += syms
            else:
                where.append("i.id IN (SELECT item_id FROM item_tickers WHERE ticker IN "
                             "(SELECT symbol FROM list_members WHERE list = ? AND removed_at IS NULL))"); args.append(list_name)
        if market_wide is True:
            where.append("i.id IN (SELECT item_id FROM item_tickers WHERE ticker IS NULL)")
        elif market_wide is False:
            where.append("i.id IN (SELECT item_id FROM item_tickers WHERE ticker IS NOT NULL)")
        if before:
            ts, _, bid = str(before).rpartition("|")
            if not ts or not bid.isdigit():
                raise ValueError("bad cursor")
            where.append("(i.sort_at < ? OR (i.sort_at = ? AND i.id < ?))"); args += [ts, ts, int(bid)]
        sql = "SELECT i.* FROM items i" + (" WHERE " + " AND ".join(where) if where else "") + \
              (" ORDER BY i.id ASC LIMIT ?" if after_id is not None else " ORDER BY i.sort_at DESC, i.id DESC LIMIT ?")
        with self._lock:
            rows = self.db.execute(sql, args + [limit + 1]).fetchall()
            page = rows[:limit]
            items = [self._item(r) for r in page]
        if after_id is not None:
            return {"items": items, "next_cursor": None, "next_after_id": page[-1]["id"] if len(rows) > limit else None}
        nxt = f"{page[-1]['sort_at']}|{page[-1]['id']}" if len(rows) > limit else None
        return {"items": items, "next_cursor": nxt}

    def search(self, q: str, limit: int = 50) -> list[dict]:
        """Items whose title or body contain every word of `q` (whole words, case-insensitive), newest first."""
        words = search_words(q)
        if not words:
            return []
        limit = max(1, min(int(limit), 500))
        with self._lock:
            return [self._item(r) for r in self._search_rows(words, limit)]

    def _search_rows(self, words, limit):
        """The search layer of this backend: SQLite FTS5. Same result set and order as the Postgres layer."""
        return self.db.execute(
            "SELECT i.* FROM items_fts f JOIN items i ON i.id = f.rowid WHERE items_fts MATCH ? "
            "ORDER BY i.sort_at DESC, i.id DESC LIMIT ?", (" ".join(f'"{w}"' for w in words), limit)).fetchall()

    def ticker_news(self, symbol: str, **kwargs) -> dict:
        return self.query(ticker=symbol, **kwargs)

    def source_counts(self) -> dict:
        with self._lock:
            return {r["source"]: r["n"] for r in self.db.execute(
                "SELECT source, COUNT(*) AS n FROM items GROUP BY source ORDER BY source")}

    # one-time lookups (lookup.py): the log and the explicit purge --------------------------------------------------------
    def record_lookup(self, symbol, provider, items_fetched, items_new, requests, at=None) -> int:
        """Append one row to the lookup log (never updated or deleted); returns its id."""
        stamp = _input_time(at or self.clock.now())
        with self._lock, self.db:
            self.db.execute("INSERT INTO adhoc_lookups (symbol, looked_up_at, provider, items_fetched, items_new, requests)"
                            " VALUES (?,?,?,?,?,?)", (symbol, stamp, provider, int(items_fetched), int(items_new), int(requests)))
            return self.db.execute("SELECT MAX(id) FROM adhoc_lookups").fetchone()[0]

    def lookups(self, symbol=None, limit=50) -> list[dict]:
        """The lookup log, newest first."""
        where, args = ("WHERE symbol = ? ", [symbol.upper()]) if symbol else ("", [])
        with self._lock:
            rows = self.db.execute(f"SELECT * FROM adhoc_lookups {where}ORDER BY id DESC LIMIT ?",
                                   args + [max(1, min(int(limit), 500))]).fetchall()
        return [{k: r[k] for k in ("id", "symbol", "looked_up_at", "provider", "items_fetched", "items_new", "requests")} for r in rows]

    def lookup_purge_ids(self, symbols, source) -> tuple[list[int], int]:
        """(ids that may go, count kept because another symbol claims them). An item of `source` is purgeable when it is tagged
        (method provider_symbols, confidence >= 0.5) to one of `symbols` and to no ticker outside `symbols` at confidence >= 0.5
        (any method, so a rule match on a watched ticker protects it too)."""
        marks = ",".join("?" * len(symbols))
        with self._lock:
            claimed = [r[0] for r in self.db.execute(
                "SELECT DISTINCT i.id FROM items i JOIN item_tickers t ON t.item_id = i.id WHERE i.source = ? AND "
                f"t.method = 'provider_symbols' AND t.confidence >= 0.5 AND t.ticker IN ({marks}) ORDER BY i.id", [source, *symbols])]
            shared = {r[0] for r in self.db.execute(
                "SELECT DISTINCT t.item_id FROM item_tickers t JOIN items i ON i.id = t.item_id WHERE i.source = ? AND "
                f"t.ticker IS NOT NULL AND t.confidence >= 0.5 AND t.ticker NOT IN ({marks})", [source, *symbols])}
        ids = [i for i in claimed if i not in shared]
        return ids, len(claimed) - len(ids)

    def _delete_search_rows(self, item_id) -> None:
        self.db.execute("DELETE FROM items_fts WHERE rowid = ?", (item_id,))

    def delete_items(self, ids, source) -> int:
        """The one explicit deletion of news (`newsfeeder lookup purge`): items of `source` only, with their tags, search rows and
        pending outbox facts. Anything not of `source` is left alone whatever the ids say. Returns how many items went."""
        n = 0
        with self._lock, self.db:
            for i in ids:
                if self.db.execute("SELECT 1 FROM items WHERE id = ? AND source = ?", (i, source)).fetchone() is None:
                    continue
                self._delete_search_rows(i)
                self.db.execute("DELETE FROM item_tickers WHERE item_id = ?", (i,))
                self.db.execute("DELETE FROM facts WHERE item_id = ?", (i,))
                self.db.execute("DELETE FROM outbox WHERE kind = 'news_item' AND ref = ?", (str(i),))
                self.db.execute("DELETE FROM items WHERE id = ?", (i,))
                n += 1
        return n

    def audit_purge(self, actor, reason, subject, old, new) -> None:
        """One history row (the lists_history table, subject `lookup-purge:...`) for a purge."""
        with self._lock, self.db:
            self.db.execute("INSERT INTO lists_history (at, actor, reason, subject, old_value, new_value) VALUES (?,?,?,?,?,?)",
                            (fmt_time(self.clock.now()), actor, reason, subject, old, new))

    # daily vendor counts (counts.py): append-only versions and the point-in-time read ---------------------------------
    def add_count_versions(self, rows, *, source, ingest_time, retro) -> tuple[int, int]:
        """Store each row ({symbol, day, count, vendor_norm, suspect_outage}) as a NEW version only when its count or vendor_norm
        differs from the latest stored version of that (symbol, day). Returns (new, unchanged). Nothing is updated or deleted."""
        stamp = _input_time(ingest_time)
        new = unchanged = 0
        with self._lock, self.db:
            for r in rows:
                norm = None if r.get("vendor_norm") is None else float(r["vendor_norm"])
                last = self.db.execute("SELECT count, vendor_norm, suspect_outage FROM news_counts WHERE symbol = ? AND day = ? ORDER BY id DESC LIMIT 1",
                                       (r["symbol"], r["day"])).fetchone()
                # a flag that turns ON is a change (another ticker's revision can make the whole day an outage); one that would turn off is not
                # (a run over fewer tickers cannot tell), so a stored flag is never cleared without a new count
                flag_on = bool(r.get("suspect_outage")) and not (last is not None and last["suspect_outage"])
                if last is not None and not flag_on and int(last["count"]) == int(r["count"]) and \
                        (last["vendor_norm"] is None) == (norm is None) and (norm is None or float(last["vendor_norm"]) == norm):
                    unchanged += 1
                    continue
                self.db.execute("INSERT INTO news_counts (symbol, day, count, vendor_norm, source, ingest_time, retro, suspect_outage)"
                                " VALUES (?,?,?,?,?,?,?,?)", (r["symbol"], r["day"], int(r["count"]), norm, source, stamp,
                                                             1 if retro else 0, 1 if r.get("suspect_outage") else 0))
                new += 1
        return new, unchanged

    def counts_asof(self, symbols, day_from=None, day_to=None, as_of=None) -> list[dict]:
        """The latest version of each (symbol, day) known at `as_of` (ingest_time <= as_of; None = no bound, i.e. the latest), for
        `symbols` and days day_from..day_to inclusive ('YYYY-MM-DD'), sorted by (symbol, day)."""
        symbols = list(symbols)
        if not symbols:
            return []
        where, args = [f"c.symbol IN ({','.join('?' * len(symbols))})"], list(symbols)
        if day_from:
            where.append("c.day >= ?"); args.append(day_from)
        if day_to:
            where.append("c.day <= ?"); args.append(day_to)
        bound, bargs = "", []
        if as_of is not None:
            bound, bargs = " AND d.ingest_time <= ?", [_input_time(as_of)]
            where.append("c.ingest_time <= ?"); args.append(bargs[0])
        sql = ("SELECT c.symbol, c.day, c.count, c.vendor_norm, c.source, c.ingest_time, c.retro, c.suspect_outage FROM news_counts c "
               "WHERE " + " AND ".join(where) + " AND c.id = (SELECT MAX(d.id) FROM news_counts d WHERE d.symbol = c.symbol AND d.day = c.day"
               + bound + ") ORDER BY c.symbol, c.day")
        with self._lock:
            rows = self.db.execute(sql, args + bargs).fetchall()
        return [{k: r[k] for k in ("symbol", "day", "count", "vendor_norm", "source", "ingest_time", "retro", "suspect_outage")} for r in rows]

    # settings (the user's choices) --------------------------------------------------------------------------
    def get_setting(self, key: str, default=None):
        with self._lock:
            r = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return json.loads(r["value"]) if r else default

    def set_setting(self, key: str, value, *, actor: str, reason: str) -> bool:
        """Store a setting (JSON); returns False and writes nothing when it equals the stored value. Every change is a
        history row."""
        if not actor or not reason:
            raise ValueError("a setting change needs an actor and a reason")
        new = json.dumps(value, sort_keys=True)
        stamp = fmt_time(self.clock.now())
        with self._lock, self.db:
            r = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            if r is not None and r["value"] == new:
                return False
            self.db.execute("INSERT INTO settings (key, value, updated_at) VALUES (?,?,?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                            (key, new, stamp))
            self.db.execute("INSERT INTO settings_history (at, actor, reason, key, old_value, new_value) VALUES (?,?,?,?,?,?)",
                            (stamp, actor, reason, key, r["value"] if r else None, new))
            return True

    # source health ------------------------------------------------------------------------------------------
    def record_source_health(self, source: str, ok: bool, detail: str, at: datetime) -> None:
        stamp = _input_time(at)
        detail = _clean(detail, 300)
        with self._lock, self.db:
            prev = self.db.execute("SELECT consecutive_failures, last_ok_at FROM source_health WHERE source=?",
                                   (source,)).fetchone()
            fails = 0 if ok else (prev["consecutive_failures"] + 1 if prev else 1)
            last_ok = stamp if ok else (prev["last_ok_at"] if prev else None)
            self.db.execute(
                "INSERT INTO source_health (source, ok, detail, at, last_ok_at, consecutive_failures) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(source) DO UPDATE SET ok=excluded.ok, detail=excluded.detail, at=excluded.at, "
                "last_ok_at=excluded.last_ok_at, consecutive_failures=excluded.consecutive_failures",
                (source, 1 if ok else 0, detail, stamp, last_ok, fails))
            if not ok and fails == 1 and self.sink_config() is not None:      # the transition to failing, once per outage
                self._enqueue([sink.stale_fact(source, prev["last_ok_at"] if prev else "", at)])

    def source_health(self) -> list[dict]:
        with self._lock:
            return [{"source": r["source"], "ok": bool(r["ok"]), "detail": r["detail"], "at": r["at"],
                     "last_ok_at": r["last_ok_at"], "consecutive_failures": r["consecutive_failures"]}
                    for r in self.db.execute("SELECT * FROM source_health ORDER BY source")]
