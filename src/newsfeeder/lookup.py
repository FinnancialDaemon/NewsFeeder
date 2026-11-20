"""One-time ticker news lookup: `newsfeeder lookup SYMBOL` (docs/feeds.md "One-time lookup").

ONE explicit retrieval of the news of one ticker from EODHD, written into the database. It is not a source: no subscription,
no periodic collection, no list, level, watch entry or schedule is created, and nothing in the crawler or the daemon imports
this module. Each call is one HTTP request (about 5 API calls on the EODHD paid plan) and one row in `adhoc_lookups`.

Tagging is honest about what the vendor says. EODHD's `symbols` lists EVERY ticker an article mentions, so the looked-up
symbol gets `provider_symbols` 1.0 only when it is the sole or the first entry, else 0.5 (mentioned among others); each
other listed symbol gets `provider_symbols_secondary` 0.3. The vendor's own `tags` and `sentiment` are stored in
`items.provider_meta` as vendor inputs (a model's score, never a fact); `facts` stays empty.

The token lives in `<home>/secrets/eodhd.token` (mode 600). It goes only into the request params, which are never printed,
logged, stored or put into an error text.

`purge` is the single explicit exception to "nothing here deletes news": it removes items of source `eodhd_news` only.
"""
import re
from dataclasses import dataclass, field

from newsfeeder import settings, sink
from newsfeeder.errors import ConfigError, FeedError
from newsfeeder.fetch import check_symbol
from newsfeeder.sources import EODHD_HOST, EODHD_SOURCE, EodhdNewsAdapter, Request
from newsfeeder.store import fmt_time
from newsfeeder.tagging import tag_item

PROVIDER = "eodhd"
DEFAULT_LIMIT, MAX_LIMIT = 50, 100
TOKEN_FILE = "eodhd.token"
ALLOW_COMMAND = f"newsfeeder domains allow {EODHD_HOST}"
_US_SYMBOL = re.compile(r"^[A-Z][A-Z0-9]{0,4}(?:[.-][A-Z])?\Z")      # US ticker, optionally a one-letter class (BRK.B, BRK-B)
NOTE = "tags and sentiment are vendor inputs (a vendor model's output), not facts; tickers other than the looked-up one are hints"


def eodhd_code(symbol) -> tuple[str, str]:
    """(canonical symbol, EODHD code): AAPL -> (AAPL, AAPL.US); BRK.B or BRK-B -> (BRK-B, BRK-B.US). Futures-style, exchange-
    suffixed and otherwise invalid symbols are refused."""
    if not isinstance(symbol, str):
        raise FeedError("invalid symbol")
    try:
        s = check_symbol(symbol)
    except FeedError:
        raise FeedError(f"invalid symbol {symbol!r}: give a US ticker such as AAPL or BRK.B (no futures, indices or exchange suffix)") from None
    if not _US_SYMBOL.match(s):
        raise FeedError(f"invalid symbol {symbol!r}: only US tickers (optionally one class letter, BRK.B) are supported")
    s = s.replace(".", "-")
    return s, f"{s}.US"


def check_limit(value) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= MAX_LIMIT:
        raise FeedError(f"limit must be a whole number from 1 to {MAX_LIMIT}")
    return value


def read_token(instance) -> str:
    """The EODHD token from `<home>/secrets/eodhd.token`. Refuses a missing file or one readable by others; never echoes it."""
    path = instance.secrets_dir / TOKEN_FILE
    if not path.exists():
        raise ConfigError(f"no EODHD token: put it in {path} (one line, mode 600)")
    return sink.read_token(str(path))


def vendor_symbol(code: str) -> str:
    """'AAPL.US' -> 'AAPL'; another exchange stays as given ('VOD.LSE')."""
    code = str(code).strip().upper()
    return code[:-3] if code.endswith(".US") else code


def tags_for(symbol: str, vendor_symbols) -> list[tuple]:
    """[(ticker, method, confidence)] from the vendor's `symbols` for a lookup of `symbol` (canonical)."""
    syms = []
    for c in vendor_symbols or []:
        v = vendor_symbol(c)
        if v and v not in syms:
            syms.append(v)
    primary = 1.0 if syms == [symbol] or (syms and syms[0] == symbol) else 0.5
    return [(symbol, "provider_symbols", primary)] + [(v, "provider_symbols_secondary", 0.3) for v in syms if v != symbol]


@dataclass
class LookupResult:
    symbol: str
    fetched: int = 0
    new: int = 0
    duplicate: int = 0
    rejected: int = 0
    newest: str | None = None
    oldest: str | None = None
    requests: int = 1
    note: str = NOTE


def _fail_text(e: FeedError, token: str) -> FeedError:
    """The fetcher's error without the secret, plus a hint for the statuses that mean the account, not the request."""
    text = str(e).replace(token, "***")
    m = re.search(r"HTTP (401|402|403)\b", text)
    if m:
        text = f"EODHD refused the request (HTTP {m.group(1)}): the token may be wrong or the subscription may have lapsed"
    return FeedError(text)


def run_lookup(store, fetcher, symbol, *, limit=DEFAULT_LIMIT, token, clock=None) -> LookupResult:
    """One request, items stored, one log row. Raises FeedError (nothing stored, nothing logged) on any failure."""
    canonical, code = eodhd_code(symbol)
    limit = check_limit(limit)
    clock = clock or store.clock
    try:
        fetcher.check_domain(EodhdNewsAdapter.BASE)
    except FeedError:
        raise FeedError(f"domain not allowed: {EODHD_HOST}; allow it first with: {ALLOW_COMMAND}") from None
    adapter = EodhdNewsAdapter()
    (req,) = adapter.requests({"code": code, "limit": limit, "api_token": token}, [])
    try:
        resp = fetcher.fetch(Request(req.url, req.params, req.headers))
        raw = adapter.parse(req, resp.text, EODHD_SOURCE)
    except FeedError as e:
        raise _fail_text(e, token) from None
    watch = settings.watchlist_names(store)
    res = LookupResult(canonical, fetched=len(raw), rejected=adapter.rejected)
    for it in raw:
        tags = tags_for(canonical, (it.provider_meta or {}).get("symbols"))
        tags += [t for t in tag_item(it.title, it.body, [], watch) if t[0] is not None]       # the crawler's own rules, as for any item
        _, created = store.add_item(source=it.source, url=it.url, title=it.title, body=it.body, published_at=it.published_at,
                                    published_tz=it.published_tz, fetched_at=clock.now(), lang=it.lang, tags=tags,
                                    provider_meta=it.provider_meta)
        res.new += created
    res.duplicate = res.fetched - res.new
    when = sorted(it.published_at for it in raw if it.published_at is not None)
    if when:
        res.oldest, res.newest = fmt_time(when[0]), fmt_time(when[-1])
    store.record_lookup(canonical, PROVIDER, res.fetched, res.new, res.requests)
    return res


# ---- purge: the one explicit deletion of news --------------------------------------------------------------------
@dataclass
class PurgeResult:
    symbols: list
    candidates: list = field(default_factory=list)
    kept_shared: int = 0
    deleted: int = 0
    applied: bool = False


def purge(store, symbols, *, apply: bool = False, actor: str = "user:cli") -> PurgeResult:
    """Delete items of source `eodhd_news` that are tagged (provider_symbols, confidence >= 0.5) to one of `symbols` and to no
    other ticker at confidence >= 0.5. Dry run unless `apply`. Never touches another source. A real purge writes one history row."""
    canon = sorted({eodhd_code(s)[0] for s in symbols})
    if not canon:
        raise FeedError("give at least one symbol")
    ids, shared = store.lookup_purge_ids(canon, EODHD_SOURCE)
    res = PurgeResult(canon, ids, shared)
    if apply:
        res.deleted = store.delete_items(ids, EODHD_SOURCE)
        res.applied = True
        store.audit_purge(actor, "lookup purge", f"lookup-purge:{','.join(canon)}", None,
                          f"deleted {res.deleted} item(s) of {EODHD_SOURCE}; kept {shared} shared with another symbol")
    return res
