"""The user's choices, as stored in `news.db` (mechanism vs politics: nothing here has a shipped default).

Keys: `news_sources` (list of source dicts), `news_allowed_domains` (list of hosts), `news_company_names`
({SYMBOL: [names]}), `news_watchlist` ([SYMBOL], the legacy flat watchlist; named lists are in the `lists` tables, see lists.py), `contact` (the address sent to SEC in the User-Agent).
"""
SOURCES_KEY, DOMAINS_KEY, NAMES_KEY = "news_sources", "news_allowed_domains", "news_company_names"
WATCH_KEY, CONTACT_KEY = "news_watchlist", "contact"


def stored_sources(store) -> list[dict]:
    value = store.get_setting(SOURCES_KEY, [])
    return [dict(s) for s in value] if isinstance(value, list) else []


def stored_domains(store) -> list[str]:
    value = store.get_setting(DOMAINS_KEY, [])
    return sorted(value) if isinstance(value, list) else []


def stored_names(store) -> dict:
    value = store.get_setting(NAMES_KEY, {})
    return {k: list(v) for k, v in value.items()} if isinstance(value, dict) else {}


def stored_watch(store) -> list[str]:
    value = store.get_setting(WATCH_KEY, [])
    return sorted(set(value)) if isinstance(value, list) else []


def watchlist_names(store) -> dict:
    """{SYMBOL: [company names]} for ticker matching and per-ticker feeds: the legacy watchlist UNION every list member,
    each symbol once, with the names the user stored."""
    from newsfeeder import lists          # lazy: lists imports this module
    names = stored_names(store)
    return {s: list(names.get(s, [])) for s in lists.watched_symbols(store)}
