"""News source adapters: turn one configured source into HTTP requests and its responses into `RawItem`s.

Mechanism only. Which sources are enabled, their intervals and the watchlist are user politics held in `news.db` (settings);
nothing here is enabled by default. `EXAMPLE_SOURCES` is a shipped list, example, not a recommendation, adopted
only when the user enables an entry.

Outside text (titles, bodies) is data: parsers extract fields, strip markup and cap lengths; nothing is executed or
treated as an instruction. Adapters do no network I/O: they build `Request`s and parse text. `HttpFetcher` does the I/O
(User-Agent with the user's contact, domain allow-list, retries with backoff, size cap, conditional GET).
"""
import json
import re
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html import unescape
from urllib.parse import urlsplit

import httpx

from newsfeeder import sink
from newsfeeder.errors import FeedError
from newsfeeder.fetch import (EDGAR, MAX_BYTES, NO_FILINGS, RETRIES, RETRY_STATUS, _iso, check_symbol, parse_edgar_atom,
                              user_agent)

MAX_TITLE = 500
MAX_BODY = 5000
_TAG_RE = re.compile(r"<[^>]*>")
_WS_RE = re.compile(r"\s+")


@dataclass(frozen=True)
class Request:
    url: str
    params: dict = field(default_factory=dict, repr=False)      # may carry an API key: never in a repr, log or traceback
    headers: dict = field(default_factory=dict, repr=False)     # same
    symbol: str | None = None     # set when the request is for one watchlist symbol


@dataclass
class RawItem:
    source: str
    url: str
    title: str
    body: str
    published_at: datetime | None
    published_tz: str | None
    tickers: list[str] = field(default_factory=list)   # source metadata tickers (method source_meta)
    lang: str | None = None
    filing: dict | None = None     # {accession, form} from structured fields (SEC feed only); never from the title
    provider_meta: dict | None = None   # a vendor's own tags/scores/symbols (EODHD lookup only): vendor inputs, never facts


@dataclass
class Response:
    status: int
    text: str = ""
    headers: dict = field(default_factory=dict)


def clean_text(text, limit: int) -> str:
    """Markup removed, entities decoded, whitespace collapsed, length capped."""
    t = _WS_RE.sub(" ", unescape(_TAG_RE.sub(" ", str(text or "")))).strip()
    return t[:limit]


def _dt(text) -> datetime | None:
    try:
        return datetime.fromisoformat(_iso(str(text)))
    except (TypeError, ValueError):
        return None


def _http_url(url) -> bool:
    return isinstance(url, str) and url.startswith(("http://", "https://"))


def _text(el, tag: str) -> str:
    """All text under a child element, including text inside unescaped inline markup."""
    child = el.find(tag)
    return "".join(child.itertext()) if child is not None else ""


def parse_rss_items(text: str, source: str, symbol: str | None = None) -> list[RawItem]:
    """RSS 2.0 -> items. An item without a parsable time is kept with published_at None (the store flags it)."""
    try:
        root = ET.fromstring(text)
    except ET.ParseError as e:
        raise FeedError(f"{source}: unreadable feed") from e
    out = []
    for it in root.iterfind("./channel/item"):
        link = (it.findtext("link") or "").strip()
        title = clean_text(_text(it, "title"), MAX_TITLE)
        if not title or not _http_url(link):
            continue
        when = _dt(it.findtext("pubDate"))
        out.append(RawItem(source, link, title, clean_text(_text(it, "description"), MAX_BODY), when,
                           "UTC" if when else None, [symbol] if symbol else []))
    return out


class Adapter:
    """Base: `requests(params, symbols)` -> list[Request]; `parse(request, text, source)` -> list[RawItem]."""
    per_symbol = False

    def requests(self, params: dict, symbols: list[str]) -> list[Request]:
        raise NotImplementedError

    def parse(self, request: Request, text: str, source: str) -> list[RawItem]:
        raise NotImplementedError


class RssAdapter(Adapter):
    """params: url (required). One feed, no ticker metadata (tagging by the watchlist match happens later)."""

    def requests(self, params, symbols):
        url = params.get("url")
        if not _http_url(url):
            raise FeedError("rss source needs an http(s) url")
        return [Request(url)]

    def parse(self, request, text, source):
        return parse_rss_items(text, source)


_ATOM = "{http://www.w3.org/2005/Atom}"


def _atom_link(entry) -> str:
    """The entry's alternate link (or the first one with an href)."""
    links = [(l.get("rel", "alternate"), (l.get("href") or "").strip()) for l in entry.iterfind(f"{_ATOM}link")]
    for rel, href in links:
        if rel == "alternate" and _http_url(href):
            return href
    return next((href for _, href in links if _http_url(href)), "")


def parse_atom_items(text: str, source: str) -> list[RawItem]:
    """Atom 1.0 -> items. Same rules as RSS: no title or no http(s) link drops the entry; no parsable time keeps it undated."""
    try:
        root = ET.fromstring(text)
    except ET.ParseError as e:
        raise FeedError(f"{source}: unreadable feed") from e
    if root.tag != f"{_ATOM}feed":
        raise FeedError(f"{source}: not an Atom feed")
    out = []
    for e in root.iterfind(f"{_ATOM}entry"):
        link = _atom_link(e)
        title = clean_text("".join(e.find(f"{_ATOM}title").itertext()) if e.find(f"{_ATOM}title") is not None else "", MAX_TITLE)
        if not title or not link:
            continue
        body = next(("".join(c.itertext()) for c in (e.find(f"{_ATOM}summary"), e.find(f"{_ATOM}content")) if c is not None), "")
        when = _dt(e.findtext(f"{_ATOM}published") or e.findtext(f"{_ATOM}updated"))
        out.append(RawItem(source, link, title, clean_text(body, MAX_BODY), when, "UTC" if when else None))
    return out


class AtomAdapter(Adapter):
    """params: url (required). One Atom feed, no ticker metadata (tagging by the watchlist match happens later)."""

    def requests(self, params, symbols):
        url = params.get("url")
        if not _http_url(url):
            raise FeedError("atom source needs an http(s) url")
        return [Request(url)]

    def parse(self, request, text, source):
        return parse_atom_items(text, source)


class CompanyRssAdapter(Adapter):
    """params: url_template with {symbol} (e.g. a company investor-relations feed). One request per watchlist symbol."""
    per_symbol = True

    def requests(self, params, symbols):
        tpl = params.get("url_template", "")
        if "{symbol}" not in tpl:
            raise FeedError("company rss source needs a url_template with {symbol}")
        return [Request(tpl.replace("{symbol}", check_symbol(s)), symbol=check_symbol(s)) for s in symbols]

    def parse(self, request, text, source):
        return parse_rss_items(text, source, request.symbol)


class YahooRssAdapter(CompanyRssAdapter):
    """Optional Yahoo Finance per-ticker headline feed. Terms of use are the user's to check."""

    def requests(self, params, symbols):
        base = params.get("url", "https://feeds.finance.yahoo.com/rss/2.0/headline")
        return [Request(base, {"s": check_symbol(s), "region": "US", "lang": "en-US"}, symbol=check_symbol(s)) for s in symbols]


def edgar_count(value) -> str:
    """The SEC rejects any other `count` with HTTP 400 (allowed: 10, 20, ... 100, 500): round up to a multiple of 10, cap at 100."""
    try:
        n = int(value)
    except (TypeError, ValueError):
        n = 20
    return str(min(100, max(10, -(-n // 10) * 10)))


class SecEdgarAdapter(Adapter):
    """SEC filings Atom feed per watchlist symbol. Funds have no filings feed and are not requested.

    params: count (default 20; rounded up to a multiple of 10, because the SEC answers HTTP 400 to any other value), type.
    """
    per_symbol = True

    def requests(self, params, symbols):
        return [Request(EDGAR, {"action": "getcompany", "CIK": check_symbol(s), "type": params.get("type", ""),
                                "count": edgar_count(params.get("count", 20)), "output": "atom"}, symbol=check_symbol(s))
                for s in symbols if check_symbol(s) not in NO_FILINGS]

    def parse(self, request, text, source):
        try:
            rows = parse_edgar_atom(text, limit=100)
        except ET.ParseError as e:
            raise FeedError(f"{source}: {request.symbol}: no filings feed") from e
        return [RawItem(source, r["url"], clean_text(f"{request.symbol} {r['title']}", MAX_TITLE), "", _dt(r["published_at"]),
                        "UTC", [request.symbol], filing=sink.filing_meta(r["url"], r.get("form"))) for r in rows]


class FinnhubAdapter(Adapter):
    """Finnhub company news (needs an API key, kept outside the repo). params: api_key (str or callable), days (lookback).

    The key goes in a header, never in the URL, so it cannot leak into logs or error text.
    """
    per_symbol = True
    BASE = "https://finnhub.io/api/v1/company-news"

    def __init__(self, now=None):
        self._now = now or (lambda: datetime.now(timezone.utc))

    def requests(self, params, symbols):
        key = params.get("api_key")
        key = key() if callable(key) else key
        if not key:
            raise FeedError("finnhub needs an API key")
        now = self._now()
        start = datetime.fromtimestamp(now.timestamp() - 86400 * int(params.get("days", 2)), timezone.utc)
        return [Request(self.BASE, {"symbol": check_symbol(s), "from": start.date().isoformat(), "to": now.date().isoformat()},
                        {"X-Finnhub-Token": key}, symbol=check_symbol(s)) for s in symbols]

    def parse(self, request, text, source):
        try:
            rows = json.loads(text)
        except ValueError as e:
            raise FeedError(f"{source}: unreadable response") from e
        if not isinstance(rows, list):
            raise FeedError(f"{source}: unexpected response")
        out = []
        for r in rows:
            if not isinstance(r, dict) or not _http_url(r.get("url")):
                continue
            title = clean_text(r.get("headline"), MAX_TITLE)
            if not title:
                continue
            ts = r.get("datetime")
            try:
                when = datetime.fromtimestamp(int(ts), timezone.utc) if ts else None
            except (TypeError, ValueError, OverflowError, OSError):
                when = None
            out.append(RawItem(source, r["url"], title, clean_text(r.get("summary"), MAX_BODY), when,
                               "UTC" if when else None, [request.symbol]))
        return out


EODHD_SOURCE = "eodhd_news"
EODHD_HOST = "eodhd.com"
_VENDOR_SYMBOL = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,15}\Z")
_SENTIMENT_KEYS = ("polarity", "neg", "neu", "pos")
MAX_META_TAGS, MAX_META_SYMBOLS, MAX_META_TAG_LEN = 50, 100, 60


def _eodhd_meta(r: dict) -> dict:
    """The vendor's tags, sentiment and symbols, cleaned: short plain strings and finite numbers only."""
    def strings(value, limit, size, pattern=None):
        out = []
        for v in value if isinstance(value, list) else []:
            t = clean_text(v, size) if isinstance(v, str) else ""
            t = t.upper() if pattern else t
            if t and (pattern is None or pattern.match(t)) and t not in out:
                out.append(t)
        return out[:limit]
    sent = r.get("sentiment") if isinstance(r.get("sentiment"), dict) else {}
    scores = {k: float(sent[k]) for k in _SENTIMENT_KEYS if isinstance(sent.get(k), (int, float)) and not isinstance(sent.get(k), bool)
              and abs(float(sent[k])) < 1e9}
    return {"vendor": "eodhd", "tags": strings(r.get("tags"), MAX_META_TAGS, MAX_META_TAG_LEN),
            "sentiment": scores, "symbols": strings(r.get("symbols"), MAX_META_SYMBOLS, 16, _VENDOR_SYMBOL)}


class EodhdNewsAdapter(Adapter):
    """EODHD `/api/news` for ONE ticker, used by the explicit one-time lookup (lookup.py). Deliberately NOT in `ADAPTERS` and not
    an example source: it cannot be enabled, scheduled or crawled. params: code (EODHD code, e.g. AAPL.US), limit, api_token
    (the secret; it goes only in the request params, which are never printed). `rejected` counts items refused by the last parse."""
    per_symbol = False
    BASE = f"https://{EODHD_HOST}/api/news"

    def __init__(self):
        self.rejected = 0

    def requests(self, params, symbols):
        token = params.get("api_token")
        token = token() if callable(token) else token
        if not token:
            raise FeedError("eodhd needs an API token")
        return [Request(self.BASE, {"s": params["code"], "limit": str(params["limit"]), "fmt": "json", "api_token": token})]

    def parse(self, request, text, source):
        try:
            rows = json.loads(text)
        except ValueError as e:
            raise FeedError(f"{source}: unreadable response; nothing stored") from e
        if not isinstance(rows, list):
            raise FeedError(f"{source}: unexpected response (not a list); nothing stored")
        out, self.rejected = [], 0
        for r in rows:
            link = r.get("link") if isinstance(r, dict) else None
            title = clean_text(r.get("title"), MAX_TITLE) if isinstance(r, dict) else ""
            if not title or not _http_url(link):
                self.rejected += 1
                continue
            when = _dt(r.get("date")) if r.get("date") else None
            out.append(RawItem(source, link, title, clean_text(r.get("content"), MAX_BODY), when, "UTC" if when else None,
                               provider_meta=_eodhd_meta(r)))
        return out


ADAPTERS = {"rss": RssAdapter, "atom": AtomAdapter, "company_rss": CompanyRssAdapter, "yahoo_rss": YahooRssAdapter,
            "sec_edgar": SecEdgarAdapter, "finnhub": FinnhubAdapter}

# Example, not a recommendation. None is enabled until the user adopts it (`newsfeeder sources enable`).
EXAMPLE_SOURCES = [
    {"name": "sec_edgar", "adapter": "sec_edgar", "params": {}, "interval_s": 3600},
    {"name": "fed_press", "adapter": "rss", "params": {"url": "https://www.federalreserve.gov/feeds/press_all.xml"}, "interval_s": 1800},
    {"name": "treasury_press", "adapter": "rss", "params": {"url": "https://home.treasury.gov/news/press-releases/rss"}, "interval_s": 1800},
    {"name": "company_ir", "adapter": "company_rss", "params": {"url_template": ""}, "interval_s": 3600},   # user supplies the template
    {"name": "fed_monetary", "adapter": "rss", "params": {"url": "https://www.federalreserve.gov/feeds/press_monetary.xml"}, "interval_s": 1800},
    {"name": "ecb_press", "adapter": "rss", "params": {"url": "https://www.ecb.europa.eu/rss/press.html"}, "interval_s": 3600},
    {"name": "sec_press", "adapter": "rss", "params": {"url": "https://www.sec.gov/news/pressreleases.rss"}, "interval_s": 3600},
    {"name": "cnbc_bonds", "adapter": "rss", "params": {"url": "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=10000664"}, "interval_s": 900},
    {"name": "marketwatch_bulletins", "adapter": "rss", "params": {"url": "https://feeds.content.dowjones.io/public/rss/mw_bulletins"}, "interval_s": 900},
    {"name": "fxstreet", "adapter": "rss", "params": {"url": "https://www.fxstreet.com/rss/news"}, "interval_s": 900},
    {"name": "oilprice", "adapter": "rss", "params": {"url": "https://oilprice.com/rss/main"}, "interval_s": 1800},
    {"name": "cointelegraph", "adapter": "rss", "params": {"url": "https://cointelegraph.com/rss"}, "interval_s": 900},
    {"name": "sec_litigation", "adapter": "rss", "params": {"url": "https://www.sec.gov/enforcement-litigation/litigation-releases/rss"}, "interval_s": 3600},
    {"name": "sec_current_8k", "adapter": "atom", "params": {"url": "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=8-K&count=100&output=atom"}, "interval_s": 900},   # every filer, not only the watchlist
    {"name": "bea_releases", "adapter": "rss", "params": {"url": "https://apps.bea.gov/rss/rss.xml"}, "interval_s": 3600},
    {"name": "census_indicators", "adapter": "rss", "params": {"url": "https://www.census.gov/economic-indicators/indicator.xml"}, "interval_s": 3600},
    {"name": "cftc_press", "adapter": "rss", "params": {"url": "https://www.cftc.gov/RSS/RSSGP/rssgp.xml"}, "interval_s": 3600},
    {"name": "finra_notices", "adapter": "rss", "params": {"url": "https://www.finra.org/rules-guidance/notices/rss"}, "interval_s": 3600},
    {"name": "nasdaq_trader_news", "adapter": "rss", "params": {"url": "https://www.nasdaqtrader.com/rss.aspx?feed=currentheadlines&categorylist=2,6,7"}, "interval_s": 1800},
    {"name": "bls_cpi", "adapter": "atom", "params": {"url": "https://www.bls.gov/feed/cpi.rss"}, "interval_s": 3600},
    {"name": "yahoo_rss", "adapter": "yahoo_rss", "params": {}, "interval_s": 900},
    {"name": "finnhub", "adapter": "finnhub", "params": {"days": 2}, "interval_s": 900},
]
EXAMPLE_ALLOWED_DOMAINS = ["www.sec.gov", "www.federalreserve.gov", "home.treasury.gov", "feeds.finance.yahoo.com", "finnhub.io",
                           "www.ecb.europa.eu", "search.cnbc.com", "feeds.content.dowjones.io", "www.fxstreet.com", "oilprice.com",
                           "cointelegraph.com", "apps.bea.gov", "www.census.gov", "www.cftc.gov", "www.finra.org",
                           "www.nasdaqtrader.com", "www.bls.gov"]


_ADAPTER_HOSTS = {"sec_edgar": "www.sec.gov", "yahoo_rss": "feeds.finance.yahoo.com", "finnhub": "finnhub.io"}


def example_host(entry: dict) -> str | None:
    """The one host an example source fetches, or None when the user supplies it (a url template)."""
    url = (entry.get("params") or {}).get("url")
    if url:
        return (urlsplit(url).hostname or "").lower() or None
    return _ADAPTER_HOSTS.get(entry["adapter"])


def example_needs(entry: dict) -> str | None:
    """What the user must still supply before the source works: 'key' (an API key file), 'template' (a url) or None."""
    if entry["adapter"] == "finnhub":
        return "key"
    if entry["adapter"] == "company_rss":
        return "template"
    return None


def make_adapter(name: str, **kw) -> Adapter:
    try:
        cls = ADAPTERS[name]
    except KeyError:
        raise FeedError(f"unknown adapter {name!r}") from None
    return cls(**kw) if name == "finnhub" else cls()


class HttpFetcher:
    """GET with a domain allow-list, User-Agent, retries with backoff, size cap and conditional GET (ETag/Last-Modified).

    `fetch` returns a Response; 304 is returned as is. Failures raise FeedError. Injectable client and sleep for tests.
    """

    def __init__(self, allowed_domains, *, client: httpx.Client | None = None, contact: str | None = None, sleep=time.sleep,
                 min_interval: float = 0.0, host_intervals: dict | None = None):
        self.allowed = frozenset(d.lower() for d in allowed_domains)
        self.client = client or httpx.Client(timeout=20, follow_redirects=False, headers={"User-Agent": user_agent(contact)})
        self._sleep = sleep
        self._min_interval = min_interval
        self._host_intervals = {h.lower(): float(v) for h, v in (host_intervals or {}).items()}   # per-host floor
        self._last: dict[str, float] = {}

    @staticmethod
    def _read_capped(r, url: str) -> bytes:
        """Read the body in chunks and abort once MAX_BYTES is passed; the cap counts the decompressed bytes."""
        try:
            if int(r.headers.get("Content-Length", 0)) > MAX_BYTES:
                raise FeedError(f"{url}: response too large")
        except ValueError:
            pass
        buf = bytearray()
        for chunk in r.iter_bytes():          # decoded (decompressed) chunks
            buf += chunk
            if len(buf) > MAX_BYTES:
                raise FeedError(f"{url}: response too large")
        return bytes(buf)

    def check_domain(self, url: str) -> None:
        host = (urlsplit(url).hostname or "").lower()
        if host not in self.allowed:
            raise FeedError(f"domain not allowed: {host or url}")

    def fetch(self, req: Request, validators: dict | None = None) -> Response:
        self.check_domain(req.url)
        headers = dict(req.headers)
        for k, h in (("etag", "If-None-Match"), ("last_modified", "If-Modified-Since")):
            if validators and validators.get(k):
                headers[h] = validators[k]
        host = urlsplit(req.url).hostname
        for attempt in range(RETRIES + 1):
            wait = self._host_intervals.get((host or "").lower(), self._min_interval) - (time.monotonic() - self._last.get(host, -1e9))
            if wait > 0:
                self._sleep(wait)
            self._last[host] = time.monotonic()
            try:
                with self.client.stream("GET", req.url, params=req.params or None, headers=headers) as r:
                    status, hdrs = r.status_code, r.headers
                    body = b""
                    if status < 300 and status != 304:
                        body = self._read_capped(r, req.url)
            except httpx.TimeoutException as e:
                if attempt < RETRIES:
                    self._sleep(2.0 ** attempt)
                    continue
                raise FeedError(f"{req.url}: {type(e).__name__}") from e
            except httpx.HTTPError as e:
                raise FeedError(f"{req.url}: {type(e).__name__}") from e
            if status in RETRY_STATUS and attempt < RETRIES:
                try:
                    delay = float(hdrs.get("Retry-After", ""))
                    if delay != delay:            # nan
                        raise ValueError
                except ValueError:
                    delay = 2.0 ** attempt
                self._sleep(min(max(delay, 0.0), 30.0))     # never negative, never beyond 30 s
                continue
            if status == 304:
                return Response(304, "", dict(hdrs))
            if status >= 300:    # redirects are not followed: the allow-list would be bypassed
                raise FeedError(f"{req.url}: HTTP {status}")
            return Response(status, body.decode(r.encoding or "utf-8", errors="replace"), dict(hdrs))
        raise FeedError(f"{req.url}: gave up")


SEC_HOST = "www.sec.gov"
SEC_MIN_INTERVAL = 0.1          # SEC fair access: at most 10 requests per second (an external rule, not a preference)


def build_fetcher(domains, contact=None, **kw) -> HttpFetcher:
    """The one fetcher factory (daemon and `crawl once`), so host pacing applies on both."""
    kw.setdefault("host_intervals", {SEC_HOST: SEC_MIN_INTERVAL})
    return HttpFetcher(domains, contact=contact, **kw)
