"""newsfeeder REST API v1 (docs/feeds.md, docs/feeds_api.md): read-only news, served from `news.db`.

`NewsApp(ctx).handle(method, path, headers, body, client)` is the whole API as a function (testable without a socket);
`make_server(ctx)` puts it behind a stdlib HTTP server. Rules that no route can bypass:
  * there is NO write route: every route is GET, anything else is 405 (the store is opened for reading here only);
  * a route's scope is checked before its handler runs, through `AuthStore.verify`; the first version serves only
    `read:untrusted` tokens (raw title and body); a `read` token (facts only, no raw text) is refused: there is no
    facts-only route, so a token can never see raw text by accident;
  * the body of an item is untrusted outside text, returned only as data in a closed set of fields (`ITEM_FIELDS`);
    nothing in it is ever interpreted, and a handler never copies a stored field it does not list;
  * every refusal is `{code, reason, rule}` (same shape as the engine API); every response carries `as_of`,
    `provider` and `quality`; every authenticated call is audited (token id, class, endpoint, status);
  * failed-token attempts are throttled per address, calls per token; no exception text reaches a client;
  * a bind beyond loopback is refused without TLS.
The store, the clock and the auth database are injected.
"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import re
import ssl
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from newsfeeder import lists as lists_mod
from newsfeeder.auth import AuthStore
from newsfeeder.clock import Clock
from newsfeeder.errors import AuthError, ConfigError

API_PREFIX = "/v1"
PROVIDER = "feeds"
SCOPE = "read:untrusted"
MAX_BODY = 4 * 1024                # no route takes a body; anything bigger is refused unread
REQUEST_TIMEOUT = 10
RATE_PER_MINUTE = 120              # per token
FAILURES_PER_MINUTE = 10           # failed token attempts per client address before it is blocked for the window
WINDOWS = ("1m", "1h", "1d", "1w", "1mo", "1y")
MAX_LIMIT = 200
DEFAULT_LIMIT = 50
QUERY_MAX = 200
CURSOR_MAX = 200
# The closed set of fields an item carries out of the API (design: source, URL, times, tickers with method/confidence).
ITEM_FIELDS = ("id", "source", "url", "title", "body", "published_at", "published_tz", "fetched_at", "lang",
               "time_estimated", "tickers", "provider_meta")
TICKER_FIELDS = ("ticker", "method", "confidence")
LOOKUP_FIELDS = ("id", "symbol", "looked_up_at", "provider", "items_fetched", "items_new", "requests")
COUNT_FIELDS = ("symbol", "day", "count", "vendor_norm", "source", "ingest_time", "retro", "suspect_outage")
COUNTS_MAX_SYMBOLS, COUNTS_MAX_DAYS = 100, 400
COUNTS_NOTE = "vendor mention counts, not relevance; vendor_norm is a vendor model score, not a fact"
DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")
SOURCE_FIELDS = ("source", "items", "last_ok", "last_at", "ok", "detail")
SYMBOL_RE = re.compile(r"^(?:[A-Z0-9][A-Z0-9.\-]{0,11}|_[A-Z]{1,6})\Z")
SOURCE_RE = re.compile(r"^[a-z0-9][a-z0-9_.:\-]{0,39}$")
NEWS_PARAMS = {"since", "until", "window", "ticker", "source", "limit", "before", "list", "market_wide",
               "fetched_since", "fetched_until", "after_id"}
LIST_NAME_RE = lists_mod.NAME_RE


class ApiError(Exception):
    """An answer the API gives instead of a result: HTTP status plus the structured refusal."""

    def __init__(self, status: int, code: str, reason: str, rule: str, extra: dict | None = None):
        super().__init__(reason)
        self.status, self.code, self.reason, self.rule, self.extra = status, code, reason, rule, extra or {}

    def body(self) -> dict:
        return {"code": self.code, "reason": self.reason, "rule": self.rule, **self.extra}


def _fail(status, code, reason, rule, **extra):
    raise ApiError(status, code, reason, rule, extra)


@dataclass
class Response:
    status: int
    body: dict | None = None
    headers: dict = field(default_factory=dict)


class _Window:
    """Counts events per key inside a sliding window, on the injected clock."""

    def __init__(self, clock: Clock, seconds: int = 60):
        self.clock, self.seconds = clock, seconds
        self._hits: dict = defaultdict(deque)
        self._lock = threading.Lock()

    def _trim(self, key):
        edge = self.clock.now() - timedelta(seconds=self.seconds)
        hits = self._hits[key]
        while hits and hits[0] <= edge:
            hits.popleft()
        if len(self._hits) > 1024:         # prune idle keys so a stream of distinct keys cannot grow memory forever
            for k in [k for k, h in self._hits.items() if not h or h[-1] <= edge]:
                if k != key:
                    del self._hits[k]
        return hits

    def count(self, key) -> int:
        with self._lock:
            return len(self._trim(key))

    def add(self, key) -> int:
        with self._lock:
            hits = self._trim(key)
            hits.append(self.clock.now())
            return len(hits)


@dataclass
class NewsContext:
    """What the API needs, injected: a NewsStore (opened by the daemon), the auth database, the clock."""
    store: object
    auth_db: object
    clock: Clock
    rate_per_minute: int = RATE_PER_MINUTE
    failures_per_minute: int = FAILURES_PER_MINUTE


@dataclass(frozen=True)
class Route:
    method: str
    template: str
    handler: str
    scope: str | None            # None = public
    pattern: re.Pattern = field(default=None, compare=False, repr=False)

    def describe(self) -> dict:
        return {"method": self.method, "path": self.template, "scope": self.scope}


def _route(method, template, handler, scope) -> Route:
    regex = re.sub(r"\{(\w+)\}", lambda m: f"(?P<{m.group(1)}>[^/]+)", template)
    return Route(method, template, handler, scope, re.compile(f"^{regex}$"))


P = API_PREFIX
ROUTES = (        # all GET: the API has no write route
    _route("GET", f"{P}/health", "health", None),
    _route("GET", f"{P}/news", "news", SCOPE),
    _route("GET", f"{P}/news/search", "search", SCOPE),
    _route("GET", f"{P}/news/{{id}}", "item", SCOPE),
    _route("GET", f"{P}/tickers/{{symbol}}/news", "ticker_news", SCOPE),
    _route("GET", f"{P}/sources", "sources", SCOPE),
    _route("GET", f"{P}/lists", "lists", SCOPE),
    _route("GET", f"{P}/lists/{{name}}", "list_one", SCOPE),
    _route("GET", f"{P}/counts", "counts", SCOPE),       # daily vendor mention counts (versions known at as_of); collected by the daemon/CLI
    _route("GET", f"{P}/lookup", "lookups", SCOPE),      # the log of one-time lookups; running one is a CLI action, never a route
)


def _iso(value):
    return value.isoformat() if isinstance(value, datetime) else value


def public_item(row) -> dict:
    """An item reduced to ITEM_FIELDS, with times as ISO text. Whatever else the store row holds stays behind."""
    out = {k: _iso(row.get(k)) for k in ITEM_FIELDS if k != "tickers"}
    out["tickers"] = [{k: t.get(k) for k in TICKER_FIELDS} for t in (row.get("tickers") or [])]
    # a vendor's own tags and scores (EODHD lookups only), labelled by `vendor`: a model's output, never a fact; null for crawled items
    meta = row.get("provider_meta")
    out["provider_meta"] = dict(meta) if isinstance(meta, dict) and meta.get("vendor") else None
    return out


def _parse_time(value: str, name: str) -> datetime:
    try:
        when = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        _fail(422, "invalid_field", f"{name} must be an ISO 8601 time", "feeds request validation")
    if when.tzinfo is None:
        _fail(422, "invalid_field", f"{name} must carry a time zone (use Z or +00:00)", "feeds request validation")
    try:
        return when.astimezone(timezone.utc)
    except OverflowError:
        _fail(422, "invalid_field", f"{name} is out of range", "feeds request validation")


def _limit(query) -> int:
    raw = query.get("limit", str(DEFAULT_LIMIT))
    if not (raw.isascii() and raw.isdecimal()) or not 1 <= int(raw) <= MAX_LIMIT:
        _fail(422, "invalid_field", f"limit must be a whole number from 1 to {MAX_LIMIT}", "feeds request validation")
    return int(raw)


def _symbol(value: str) -> str:
    symbol = value.strip().upper()
    if not SYMBOL_RE.match(symbol):
        _fail(422, "invalid_field", "ticker must be 1-12 letters, digits, '.' or '-'", "feeds request validation")
    return symbol


def _unknown(query, allowed):
    extra = sorted(set(query) - set(allowed))
    if extra:
        _fail(422, "unknown_parameter", f"unknown parameter: {', '.join(extra)}", "feeds request validation")


class NewsApp:
    def __init__(self, ctx: NewsContext):
        self.ctx = ctx
        self._rate = _Window(ctx.clock)
        self._failures = _Window(ctx.clock)

    @staticmethod
    def route_table() -> list[dict]:
        return [r.describe() for r in ROUTES]

    # ---- entry point ------------------------------------------------------------------------------
    def handle(self, method: str, raw_path: str, headers: dict, body: bytes = b"", client: str = "-") -> Response:
        headers = {k.lower(): v for k, v in headers.items()}
        url = urlparse(raw_path)
        query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        try:
            route, params = self._match(method, url.path)
            if len(body) > MAX_BODY:
                _fail(413, "body_too_large", f"bodies are limited to {MAX_BODY} bytes", "feeds size limits")
            response = self._run(route, params, query, headers, client)
        except ApiError as e:
            response = Response(e.status, e.body())
            if e.status == 405:
                response.headers["Allow"] = response.body.pop("allow")
        except Exception:  # noqa: BLE001 - deliberately generic: no exception text, path or SQL reaches a client
            response = Response(500, {"code": "internal_error", "reason": "internal error", "rule": "-"})
        return self._decorate(response)

    def _decorate(self, response: Response) -> Response:
        if response.body is not None:
            response.body = {"as_of": self.ctx.clock.now().isoformat(), "provider": PROVIDER, "quality": "n/a",
                             **response.body}
        response.headers.setdefault("Cache-Control", "no-store")
        return response

    def _match(self, method, path):
        allowed = []
        for route in ROUTES:
            m = route.pattern.match(path)
            if m:
                if route.method == method:
                    return route, m.groupdict()
                allowed.append(route.method)
        if allowed:
            _fail(405, "method_not_allowed", f"{method} is not allowed here (the feeds API is read-only)",
                  "feeds routes", allow=", ".join(allowed))
        _fail(404, "not_found", "no such route", "feeds routes")

    # ---- authentication, rate limit, audit ----------------------------------------------------------
    def _run(self, route, params, query, headers, client) -> Response:
        if route.scope is None:
            return self._call(route, params, query)
        token = self._bearer(headers)
        if token is None:      # no credential was tried: never counted, so a client that sends none cannot lock out others
            _fail(401, "unauthenticated", "a bearer token is required", "feeds tokens")
        # Throttle per (address, presented token), not per address: local clients all share 127.0.0.1, so one bad client
        # must not lock the others out. The digest is only a key (never stored or logged with the token).
        client = (client, hashlib.sha256(token.encode("utf-8", "replace")).hexdigest()[:16])
        if self._failures.count(client) >= self.ctx.failures_per_minute:
            _fail(429, "too_many_failures", "too many failed attempts with this token from this address; wait a minute",
                  "feeds tokens")
        store = AuthStore(self.ctx.auth_db, self.ctx.clock)
        try:
            info = self._verify(store, token, route, client)
            status = 500
            try:
                if self._rate.add(info.id) > self.ctx.rate_per_minute:
                    _fail(429, "rate_limited", "too many requests for this token; wait a minute", "feeds rate limits")
                response = self._call(route, params, query)
                status = response.status
                return response
            except ApiError as e:
                status = e.status
                raise
            finally:
                store.audit_call(info, f"{route.method} {route.template}", status)
        finally:
            store.close()

    @staticmethod
    def _bearer(headers):
        scheme, _, value = headers.get("authorization", "").partition(" ")
        return value.strip() if scheme.lower() == "bearer" and value.strip() else None

    def _verify(self, store, token, route, client):
        try:
            return store.verify(token, required_scope=route.scope)
        except AuthError as e:
            message = str(e)
            if message.startswith("missing scope"):
                store.audit_denied(e, f"{route.method} {route.template}", 403)
                _fail(403, "forbidden", message, "feeds tokens")
            if message in ("token revoked", "token expired"):
                _fail(401, "unauthenticated", message, "feeds tokens")
            self._failures.add(client)
            _fail(401, "unauthenticated", message, "feeds tokens")

    def _call(self, route, params, query) -> Response:
        try:
            result = getattr(self, f"_h_{route.handler}")(params, query)
        except (ValueError, OverflowError):     # the store refuses a value it cannot use (a forged cursor); its text is not echoed
            _fail(422, "invalid_field", "a parameter has a value the store cannot use (check before)",
                  "feeds request validation")
        return result if isinstance(result, Response) else Response(200, result)

    # ---- handlers ---------------------------------------------------------------------------------
    def _h_health(self, params, query):
        """Public liveness: no item, no source name, no error text."""
        rows = self.ctx.store.source_health()
        failing = sum(1 for r in rows if not r.get("ok", True))
        return {"status": "ready", "sources": len(rows), "failing": failing}

    def _page(self, result) -> dict:
        items = result.get("items", []) if isinstance(result, dict) else list(result)
        return {"items": [public_item(i) for i in items],
                "next_cursor": result.get("next_cursor") if isinstance(result, dict) else None,
                **({"next_after_id": result["next_after_id"]} if isinstance(result, dict) and "next_after_id" in result else {})}

    def _news_args(self, query, *, ticker=None) -> dict:
        _unknown(query, NEWS_PARAMS - ({"ticker", "market_wide"} if ticker else set()))
        args = {"limit": _limit(query)}
        if "window" in query and ("since" in query):
            _fail(422, "invalid_field", "window and since are exclusive: give one", "feeds request validation")
        if "window" in query:
            if query["window"] not in WINDOWS:
                _fail(422, "invalid_field", f"window must be one of {', '.join(WINDOWS)}", "feeds request validation")
            args["window"] = query["window"]
        for name in ("since", "until"):
            if name in query:
                args[name] = _parse_time(query[name], name)
        if "since" in args and "until" in args and args["since"] > args["until"]:
            _fail(422, "invalid_field", "since is after until", "feeds request validation")
        for name in ("fetched_since", "fetched_until"):
            if name in query:
                args[name] = _parse_time(query[name], name)
        if "fetched_since" in args and "fetched_until" in args and args["fetched_since"] > args["fetched_until"]:
            _fail(422, "invalid_field", "fetched_since is after fetched_until", "feeds request validation")
        if "after_id" in query:
            raw = query["after_id"]
            if not (raw.isascii() and raw.isdecimal()) or len(raw) > 15:
                _fail(422, "invalid_field", "after_id must be a non-negative whole number", "feeds request validation")
            if "before" in query:
                _fail(422, "invalid_field", "after_id and before are exclusive: give one", "feeds request validation")
            args["after_id"] = int(raw)
        if "source" in query:
            if not SOURCE_RE.match(query["source"]):
                _fail(422, "invalid_field", "source is not a valid source name", "feeds request validation")
            args["source"] = query["source"]
        if "before" in query:
            if not query["before"] or len(query["before"]) > CURSOR_MAX:
                _fail(422, "invalid_field", "before is not a valid cursor", "feeds request validation")
            args["before"] = query["before"]
        if "list" in query:
            name = query["list"]
            if not LIST_NAME_RE.match(name):
                _fail(422, "invalid_field", "list is not a valid list name", "feeds request validation")
            if name != lists_mod.LEGACY and lists_mod.get_list(self.ctx.store, name) is None:
                _fail(404, "not_found", "no such list", "feeds resources")
            args["list_name"] = name
        if "market_wide" in query:
            if query["market_wide"] not in ("true", "false"):
                _fail(422, "invalid_field", "market_wide must be true or false", "feeds request validation")
            if query["market_wide"] == "true" and ("ticker" in query or "list" in query):
                _fail(422, "invalid_field", "market_wide=true cannot be combined with ticker or list",
                      "feeds request validation")
            args["market_wide"] = query["market_wide"] == "true"
        if ticker is not None:
            args["ticker"] = ticker
        elif "ticker" in query:
            args["ticker"] = _symbol(query["ticker"])
        return args

    def _h_news(self, params, query):
        return self._page(self.ctx.store.query(**self._news_args(query)))

    def _h_ticker_news(self, params, query):
        args = self._news_args(query, ticker=_symbol(params["symbol"]))
        return self._page(self.ctx.store.query(**args))

    def _h_search(self, params, query):
        _unknown(query, {"q", "limit"})
        q = query.get("q", "").strip()
        if not q or len(q) > QUERY_MAX:
            _fail(422, "invalid_field", f"q must be 1-{QUERY_MAX} characters", "feeds request validation")
        found = self.ctx.store.search(q, _limit(query))
        return {"items": [public_item(i) for i in (found.get("items", []) if isinstance(found, dict) else found)]}

    def _h_item(self, params, query):
        _unknown(query, set())
        raw = params["id"]
        item = self.ctx.store.get(int(raw)) if raw.isascii() and raw.isdecimal() and len(raw) < 12 else None
        if item is None:
            _fail(404, "not_found", "no such item", "feeds resources")
        return {"item": public_item(item)}

    def _h_lists(self, params, query):
        """The user's named ticker lists (read-only; changed only at the CLI). `default` is the legacy watchlist."""
        _unknown(query, set())
        store = self.ctx.store
        return {"lists": [{"name": r["name"], "description": r["description"], "created_at": r["created_at"],
                           "legacy": r["legacy"], "members": len(lists_mod.members(store, r["name"]))}
                          for r in lists_mod.list_lists(store)]}

    def _h_list_one(self, params, query):
        _unknown(query, {"history"})
        history = query.get("history", "false")
        if history not in ("true", "false"):
            _fail(422, "invalid_field", "history must be true or false", "feeds request validation")
        name = params["name"]
        row = lists_mod.get_list(self.ctx.store, name) if LIST_NAME_RE.match(name) else None
        if row is None:
            _fail(404, "not_found", "no such list", "feeds resources")
        full = lists_mod.members(self.ctx.store, name, history == "true")
        return {"name": row["name"], "description": row["description"], "created_at": row["created_at"],
                "legacy": row["legacy"], "symbols": lists_mod.list_symbols(self.ctx.store, name), "members": full}

    def _h_lookups(self, params, query):
        """The log of one-time ticker lookups (`newsfeeder lookup SYMBOL`), newest first. Read-only: a lookup is run at the CLI."""
        _unknown(query, {"symbol", "limit"})
        symbol = _symbol(query["symbol"]) if "symbol" in query else None
        rows = self.ctx.store.lookups(symbol=symbol, limit=_limit(query))
        return {"lookups": [{k: r[k] for k in LOOKUP_FIELDS} for r in rows]}

    def _h_counts(self, params, query):
        """Daily vendor mention counts: the latest version of each (symbol, day) known at `as_of` (ingest_time <= as_of)."""
        _unknown(query, {"symbols", "from", "to", "as_of"})
        raw = query.get("symbols", "")
        parts = [p for p in (x.strip() for x in raw.split(",")) if p]
        if not parts or len(parts) != len([x for x in raw.split(",")]):
            _fail(422, "invalid_field", "symbols is required: a comma-separated list of tickers", "feeds request validation")
        symbols = list(dict.fromkeys(_symbol(p).replace(".", "-") for p in parts))     # stored canonical: BRK.B -> BRK-B
        if len(symbols) > COUNTS_MAX_SYMBOLS:
            _fail(422, "invalid_field", f"at most {COUNTS_MAX_SYMBOLS} symbols per request", "feeds request validation")
        days = {}
        for name in ("from", "to"):
            if name in query:
                value = query[name]
                try:
                    if not DAY_RE.match(value):
                        raise ValueError
                    days[name] = datetime.strptime(value, "%Y-%m-%d").date()
                except ValueError:
                    _fail(422, "invalid_field", f"{name} must be a date YYYY-MM-DD", "feeds request validation")
        if "from" not in days:
            _fail(422, "invalid_field", "from is required (an unbounded range could return every stored day)", "feeds request validation")
        if "from" in days and "to" in days:
            if days["from"] > days["to"]:
                _fail(422, "invalid_field", "from is after to", "feeds request validation")
            if (days["to"] - days["from"]).days > COUNTS_MAX_DAYS:
                _fail(422, "invalid_field", f"the range is at most {COUNTS_MAX_DAYS} days", "feeds request validation")
        as_of = _parse_time(query["as_of"], "as_of") if "as_of" in query else None
        rows = self.ctx.store.counts_asof(symbols, query.get("from"), query.get("to"), as_of)
        out = [{"symbol": r["symbol"], "day": r["day"], "count": r["count"], "vendor_norm": r["vendor_norm"], "vendor": "eodhd",
                "source": r["source"], "ingest_time": r["ingest_time"], "retro": bool(r["retro"]),
                "suspect_outage": bool(r["suspect_outage"])} for r in rows]
        return {"counts": out, "as_of": (as_of or self.ctx.clock.now()).isoformat(), "note": COUNTS_NOTE}

    def _h_sources(self, params, query):
        _unknown(query, set())
        health = {r["source"]: r for r in self.ctx.store.source_health()}
        counts = self.ctx.store.source_counts()
        counts = counts if isinstance(counts, dict) else {c["source"]: c.get("items", c.get("n")) for c in counts}
        rows = []
        for name in sorted(set(health) | set(counts)):
            h = health.get(name, {})
            rows.append({"source": name, "items": counts.get(name, 0), "ok": h.get("ok"), "last_at": _iso(h.get("at")),
                         "last_ok": _iso(h.get("last_ok_at")), "detail": h.get("detail")})
        return {"sources": rows}


# ---- HTTP server ---------------------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "newsfeeder"
    timeout = REQUEST_TIMEOUT

    def log_message(self, fmt, *args):  # headers (and tokens) must never reach a log
        pass

    def _send(self, status, body, headers=None):
        data = json.dumps(body, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def handle_one_request(self):
        try:
            super().handle_one_request()
        except (ConnectionError, TimeoutError):
            self.close_connection = True
        except Exception:  # noqa: BLE001
            try:
                self._send(500, {"code": "internal_error", "reason": "internal error", "rule": "-"})
            except OSError:
                pass
            self.close_connection = True

    def _dispatch(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if length < 0:
            return self._send(400, {"code": "bad_request", "reason": "bad Content-Length", "rule": "feeds size limits"})
        if length > MAX_BODY:
            return self._send(413, {"code": "body_too_large", "reason": f"bodies are limited to {MAX_BODY} bytes",
                                    "rule": "feeds size limits"})
        body = self.rfile.read(length) if length else b""
        response = self.server.app.handle(self.command, self.path, dict(self.headers), body, self.client_address[0])
        self._send(response.status, response.body, response.headers)

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = _dispatch


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class _Server(ThreadingHTTPServer):
    request_queue_size = 64


def make_server(ctx: NewsContext, host: str = "127.0.0.1", port: int = 0,
                tls: ssl.SSLContext | None = None) -> ThreadingHTTPServer:
    """Create (not start) the API server. Beyond loopback it refuses to start without TLS."""
    if not _is_loopback(host) and tls is None:
        raise ConfigError(f"refusing to bind {host}: the feeds API is plain HTTP on loopback only; give a TLS context "
                          "or put it behind a private tunnel")
    server = _Server((host, port), Handler)
    server.daemon_threads = True
    server.app = NewsApp(ctx)
    if tls is not None:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    return server
