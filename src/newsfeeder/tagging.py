"""Rule-based ticker tagging for news items (feeds step 1, no model).

Pure mechanism: the watchlist (symbol -> company names) is the user's politics and is passed in. Order of evidence:
source metadata (confidence 1.0), cashtag / exchange-prefixed / parenthesised symbol (0.9), bare upper-case symbol
(0.8, only when the symbol is long enough and the title is not all caps), company name (0.7). Short symbols (1-2
letters) and all-caps titles need explicit context, because "A", "IT" or "ALL" are ordinary words.
Returns [(ticker, method, confidence)]; an item that matches nothing gets [(None, "watchlist_match", 0.0)] so broad
market news is kept.
"""
import re

SHORT_SYMBOL_MAX = 2          # symbols this short never match bare, only with context
MIN_NAME_LEN = 3
_VALID = re.compile(r"^(?:[A-Z][A-Z0-9.\-]{0,9}|_[A-Z]{1,6})\Z")


def _context(sym: str) -> re.Pattern:
    s = re.escape(sym)
    return re.compile(
        rf"(?<![A-Za-z0-9])\${s}(?![A-Za-z0-9])"                                   # cashtag $NVDA
        rf"|\((?:[A-Za-z]{{2,10}}\s*:\s*)?{s}\)"                                    # (NVDA) or (NASDAQ: NVDA)
        rf"|(?<![A-Za-z0-9])(?:NYSE|NASDAQ|AMEX|TSX|LSE|BMV)\s*:\s*{s}(?![A-Za-z0-9])")


def _bare(sym: str) -> re.Pattern:
    return re.compile(rf"(?<![A-Za-z0-9$.\-]){re.escape(sym)}(?![A-Za-z0-9\-]|\.[A-Za-z0-9])")


def _name(name: str) -> re.Pattern:
    return re.compile(rf"(?<![A-Za-z0-9]){re.escape(name.strip())}(?![A-Za-z0-9])", re.IGNORECASE)


def _is_all_caps(text: str) -> bool:
    letters = [c for c in text if c.isalpha()]
    return len(letters) >= 4 and all(c.isupper() for c in letters)


def tag_item(title: str, body: str, source_meta_tickers, watchlist: dict) -> list:
    title, body = title or "", body or ""
    best: dict = {}

    def put(sym, method, conf):
        if sym not in best or conf > best[sym][1]:
            best[sym] = (method, conf)

    for raw in source_meta_tickers or []:
        sym = str(raw).strip().lstrip("$").upper()
        if _VALID.match(sym):
            put(sym, "source_meta", 1.0)

    text = f"{title}\n{body}"
    caps_title = _is_all_caps(title)
    for symbol, names in (watchlist or {}).items():
        sym = str(symbol).strip().upper()
        if not _VALID.match(sym):
            continue
        if _context(sym).search(text):
            put(sym, "watchlist_match", 0.9)
        elif len(sym) > SHORT_SYMBOL_MAX and not caps_title and _bare(sym).search(text):
            put(sym, "watchlist_match", 0.8)
        for name in names or []:
            if len(name.strip()) >= MIN_NAME_LEN and _name(name).search(text):
                put(sym, "watchlist_match", 0.7)
                break

    if not best:
        return [(None, "watchlist_match", 0.0)]
    return [(s, m, c) for s, (m, c) in sorted(best.items(), key=lambda kv: (-kv[1][1], kv[0]))]
