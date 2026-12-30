"""The small helpers the news sources share: symbol check, contact and User-Agent, SEC EDGAR Atom parser, limits.

Copied from the trading system's price/news provider module and cut down to what news needs (no prices, no quotes,
no Google News client: those belong to the financial data feeder). Outside text only comes out as the structured
fields of news items; it is never executed or passed on as an instruction.
"""
import os
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from newsfeeder.errors import FeedError

# A stock/ETF symbol, or a Cboe INDEX symbol: "_" + 1-6 uppercase letters (`_VIX`; matches DataFeeder).
SYMBOL_RE = re.compile(r"^(?:[A-Z][A-Z0-9.-]{0,9}|_[A-Z]{1,6})\Z")
EDGAR = "https://www.sec.gov/cgi-bin/browse-edgar"
# SEC answers 403 to agents without a contact. The contact is the user's own address, stored in news.db
# (`newsfeeder contact set EMAIL`); the env var NEWSFEEDER_CONTACT only overrides it; the placeholder is only the
# fallback while nothing is set (`newsfeeder status` warns about that).
PLACEHOLDER_CONTACT = "noreply@example.com"
CONTACT_RE = re.compile(r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+\Z")
RETRY_STATUS = {429, 502, 503, 504}
RETRIES = 3                    # extra attempts, backoff 1s, 2s, 4s (or Retry-After, capped)
# Funds have no 10-K/10-Q/8-K feed: not collected, not an error.
NO_FILINGS = frozenset("SPY QQQ IWM DIA VOO VTI IVV SOXX SMH XLF XLE XLK XLV XLY XLP XLI XLU XLB XLC XLRE GLD SLV TLT HYG LQD EEM EFA VXX UVXY SQQQ TQQQ ARKK".split())
MAX_BYTES = 5_000_000
_NS = {"a": "http://www.w3.org/2005/Atom"}


def valid_contact(value) -> bool:
    return isinstance(value, str) and len(value) <= 120 and bool(CONTACT_RE.match(value)) and value != PLACEHOLDER_CONTACT


def resolve_contact(stored=None) -> tuple[str, str]:
    """(contact, source): env NEWSFEEDER_CONTACT overrides, then the stored setting, then the placeholder."""
    env = os.environ.get("NEWSFEEDER_CONTACT", "").strip()
    if env:
        return env, "env"
    if valid_contact(stored):
        return stored, "stored"
    return PLACEHOLDER_CONTACT, "placeholder"


def user_agent(stored=None) -> str:
    return f"newsfeeder (financial news research) {resolve_contact(stored)[0]}"


def check_symbol(symbol: str) -> str:
    s = symbol.strip().upper()
    if not SYMBOL_RE.match(s):
        raise FeedError(f"invalid symbol {symbol!r}")
    return s


def _iso(text: str) -> str:
    try:
        dt = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def parse_edgar_atom(text: str, limit: int = 15) -> list[dict]:
    """SEC EDGAR company Atom feed -> filing facts (form type, items, link, filing time)."""
    out = []
    for e in ET.fromstring(text).iterfind("a:entry", _NS):
        form = (e.find("a:category", _NS).get("term") if e.find("a:category", _NS) is not None else "") or "filing"
        link = e.find("a:link", _NS)
        updated = e.findtext("a:updated", default="", namespaces=_NS)
        items = e.findtext("a:content/a:items-desc", default="", namespaces=_NS)
        href = link.get("href", "") if link is not None else ""
        try:
            when = _iso(updated)
        except ValueError:
            continue
        if href.startswith("https://"):
            out.append({"source": "sec_edgar", "kind": "filing", "form": form, "title": f"{form} {items}".strip(), "url": href, "published_at": when})
    return out[:limit]
