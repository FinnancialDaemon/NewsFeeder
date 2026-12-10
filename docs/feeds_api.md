# newsfeeder REST API v1: the contract for other components

Audience: any component that reads news from newsfeeder: the analyst, the trading system's `mcp` server, skills, a future
dashboard. newsfeeder is a standalone project; it imports nothing from the trading system and it never calls it.
Design background and decisions: `docs/feeds.md`. If this file and the code disagree, the code wins; fix this file
(`src/newsfeeder/api.py`, `store.py`, `auth.py`, `daemon.py`, `config.py`).

The API is read-only. There is no write route (every other method is 405), and that includes the one-time ticker lookup: it is run
at the CLI (`newsfeeder lookup SYMBOL`), the API only lists the log of past lookups (`GET /v1/lookup`). The contract below is the one the news
daemon had inside the trading system (`/v1/...`, same routes, fields, errors); what changed is only where it lives,
how it is started, and how tokens are made (sections 1, 2 and 10).

## 1. Reaching it

| Item | Value |
|---|---|
| Host | `127.0.0.1` (the daemon always binds loopback) |
| Port | `--port N`, else env `NEWSFEEDER_PORT`, else **8701** (**8801** for an instance named `live`): the ports the trading system gave its news daemon, so existing callers keep working |
| Base URL | `http://127.0.0.1:8701/v1` |
| TLS | None on loopback. `make_server` refuses a non-loopback bind without a TLS context (`ConfigError`); the daemon has no option to give one. Use a private tunnel. |
| Format | JSON in and out, `Content-Type: application/json`, every response `Cache-Control: no-store` |
| Start / stop | `newsfeeder start` / `newsfeeder stop` (background, pidfile + log), `newsfeeder run` or `python -m newsfeeder` (foreground). `python -m newsfeeder --instance paper --home DIR [--port N]` takes the same arguments the trading system used to start its feeds daemon (only the module name differs). |
| Data location | `--home DIR` or env `NEWSFEEDER_HOME` (default `~/.newsfeeder`); `--instance NAME` or env `NEWSFEEDER_INSTANCE` (default `default`). Files: `<home>/instances/<name>/news.db`, `newsfeeder-auth.db`, `run/newsfeeder.pid`, `logs/newsfeeder.log`; `<home>/secrets/finnhub.key`. |
| Liveness | `GET /v1/health` returns `"status": "ready"`; a supervisor can poll it. The daemon exits 1 if `news.db` cannot be opened or the port is taken, and refuses to start when its pidfile names a live process. |

A caller should not use a proxy for loopback.

## 2. Authentication and scopes

Send `Authorization: Bearer <token>`. Tokens belong to newsfeeder (`newsfeeder-auth.db`, mode 600), not to the trading
system: they are made by the person at the machine with `newsfeeder tokens create NAME --ttl 30d [--scopes read:untrusted]`
(shown once; store it yourself, for example in a file with mode 600), and managed with `tokens list|revoke|rotate|audit`.
Shape `nf_<id>_<secret>`; only a SHA-256 of the secret is stored. Scopes: `read:untrusted` (raw title and body) and
`read` (reserved: holds no route today). Maximum lifetime 90 days (no default; the caller must pass a ttl). There is no network route that makes
a token, and no admin passphrase.

| Route | Scope required |
|---|---|
| `GET /v1/health` | none (public) |
| every other route | `read:untrusted` |

- A valid token without `read:untrusted` gets **403** `forbidden` ("missing scope: read:untrusted"). This is deliberate: the routes return raw title and body (untrusted outside text); there is no facts-only view.
- A token minted by another system (for example the trading system's `tk_...` tokens) is not recognised: **401**.

Failure modes:

| Situation | Status | `code` |
|---|---|---|
| no `Authorization: Bearer` header | 401 | `unauthenticated` |
| malformed, unknown or wrong-secret token | 401 | `unauthenticated` (reason "invalid token") |
| revoked or expired token | 401 | `unauthenticated` (reason "token revoked" / "token expired") |
| valid token without `read:untrusted` | 403 | `forbidden` |

## 3. Request rules common to all routes

- Methods: only GET. Any other method on a known path: **405** `method_not_allowed` with an `Allow: GET` header. Unknown path: **404** `not_found`.
- A request body is never used. Declared `Content-Length` over 4096 bytes: **413** `body_too_large`; a bad or negative `Content-Length`: **400** `bad_request` (HTTP layer only).
- Unknown query parameters are refused: **422** `unknown_parameter`. Routes that take no parameters (`/v1/news/{id}`, `/v1/sources`, `/v1/health`'s siblings) refuse any parameter. (`/v1/health` itself ignores query strings.)
- Times in a query must be ISO 8601 **with a time zone** (`Z` or `+00:00` etc.); a naive time is **422**. Times are converted to UTC.
- Ticker symbols: upper-cased; must match `^[A-Z0-9][A-Z0-9.\-]{0,11}$`, else 422.
- `limit`: whole number 1 to **200**, default **50**, else 422. (The store accepts up to 500; the API caps at 200.)
- Any unexpected server error: **500** `internal_error` with reason "internal error" and no detail.

## 4. Routes

All routes below need `read:untrusted` except health.

### GET /v1/health (public)

No parameters. Response:

```json
{"as_of": "...", "provider": "feeds", "quality": "n/a", "status": "ready", "sources": 3, "failing": 0}
```

`status` is always `"ready"` when the server answers (value required by `procs._wait_ready`; it was `"ok"` until the 2026-11-03 fix). `sources` = number of sources with a health row, `failing` = how many of them are not ok. No item, source name or error text.

### GET /v1/news

Latest stored news, newest first (`sort_at` = `published_at`, or `fetched_at` when the source gave no time, then id).

| Parameter | Type | Rule |
|---|---|---|
| `window` | one of `1m 1h 1d 1w 1mo 1y` | cut-off from now (`1mo` = 30 days, `1y` = 365 days). **Exclusive with `since`**: giving both is 422. |
| `since` | ISO time with zone | inclusive lower bound. |
| `until` | ISO time with zone | inclusive upper bound. `since` after `until` is 422. May be combined with `window`. |
| `ticker` | symbol | items tagged with this ticker |
| `source` | `^[a-z0-9][a-z0-9_.:\-]{0,39}$` | one source name, for example `sec_edgar` |
| `list` | `^[a-z][a-z0-9_-]{0,31}$` | items tagged with a **current member** of that list (`default` = the legacy watchlist). Unknown list: 404. Combines (AND) with `ticker`. |
| `market_wide` | `true` or `false` | `true`: only items with no ticker tag (broad market notices: Fed, Treasury, SEC, ECB). `false`: only items with at least one ticker. `true` cannot be combined with `ticker` or `list` (422). |
| `limit` | int 1-200 | default 50 |
| `fetched_since` | ISO time with zone | inclusive lower bound on when the item was **stored** (`fetched_at`), not published. Indexed. |
| `fetched_until` | ISO time with zone | inclusive upper bound on `fetched_at`. `fetched_since` after `fetched_until` is 422. |
| `after_id` | whole number | keyset cursor for ingest: items with a larger id, **oldest first**; the response then has `next_after_id` (number or `null`) instead of a cursor to follow. Exclusive with `before` (422). |
| `before` | cursor, 1-200 chars | the `next_cursor` of the previous page (opaque; do not build one). A cursor the store cannot parse is 422. |

Response:

```json
{"as_of": "2026-11-03T21:00:00+00:00", "provider": "feeds", "quality": "n/a",
 "items": [ITEM, ...], "next_cursor": "2026-11-03T14:30:00.000000Z|123"}
```

`next_cursor` is a string when more items exist, else `null`. To page: repeat the same query adding `before=<next_cursor>`. When using `window`, the cut-off is recomputed from "now" on each call, so keep the same `since` for stable paging. With `after_id`, page by passing `next_after_id` as the next `after_id` (ids only grow, so nothing is skipped or repeated).

### GET /v1/tickers/{symbol}/news

Same as `/v1/news` with the symbol from the path; the `ticker` and `market_wide` query parameters are not accepted (422 `unknown_parameter`); `list` is. Same response (with `next_cursor`).

### GET /v1/news/search

| Parameter | Type | Rule |
|---|---|---|
| `q` | text | required, 1-200 characters after trimming |
| `limit` | int 1-200 | default 50 |

Full-text search over title and body (SQLite FTS5). Each word of `q` is quoted, so FTS syntax in the text has no effect (punctuation is dropped). Newest first. Response has `items` only: **no `next_cursor` and no other parameters** (`since`, `window` etc. are 422).

### GET /v1/news/{id}

`id` is the item id (digits only). Response `{"item": ITEM, ...}`. Unknown or non-numeric id: **404** `not_found`.

### GET /v1/sources

No parameters. One row per source seen in items or health, sorted by name:

```json
{"sources": [{"source": "sec_edgar", "items": 20, "ok": true, "last_at": "...Z", "last_ok": "...Z", "detail": "..."}]}
```

`ok`, `last_at`, `last_ok`, `detail` are `null` when the source has no health row yet (field names `SOURCE_FIELDS`: source, items, last_ok, last_at, ok, detail). `detail` is short crawl text (cleaned, at most 300 characters); treat it as outside text too.

### GET /v1/lists

No parameters. The user's named ticker lists (plain lists, no levels), sorted by name, plus the reserved `default` (`legacy: true`) while the legacy flat watchlist is not empty:

```json
{"lists": [{"name": "semis", "description": "chips", "created_at": "...Z", "legacy": false, "members": 2}]}
```

`members` counts current members. Lists are created and changed only at the CLI (`newsfeeder lists ...`); there is no write route.

### GET /v1/lists/{name}

| Parameter | Type | Rule |
|---|---|---|
| `history` | `true` or `false` | default `false`; `true` also returns removed members (with `removed_at`) in `members` |

```json
{"name": "semis", "description": "chips", "created_at": "...Z", "legacy": false,
 "symbols": ["NVDA"], "members": [{"symbol": "NVDA", "added_at": "...Z", "removed_at": null}]}
```

`symbols` is always the current members, sorted. Unknown or malformed name: 404. A symbol may be in several lists; the crawler tags and fetches it once.

### GET /v1/lookup

Parameters: `symbol` (optional, same rule as `ticker`), `limit` (1-200, default 50). The log of one-time lookups (`newsfeeder lookup SYMBOL`), newest first. Closed set `LOOKUP_FIELDS`:

```json
{"lookups": [{"id": 3, "symbol": "AAPL", "looked_up_at": "...Z", "provider": "eodhd", "items_fetched": 50, "items_new": 12, "requests": 1}]}
```

The log is append-only. A lookup is not a subscription: it creates no source, list or schedule. POST here is 405 like everywhere else; there is no lookup write route.

### GET /v1/counts

Parameters: `symbols` (required, comma-separated, 1-100, same rule as `ticker`), `from` / `to` (optional dates `YYYY-MM-DD`, at most 400 days apart), `as_of` (optional ISO 8601 time with a zone: the versions known then; default the latest). Daily vendor mention counts (EODHD), the latest version of each (symbol, day) with `ingest_time <= as_of`, sorted by (symbol, day). A symbol or day with nothing stored is simply absent (never 0).

```json
{"counts": [{"symbol": "XLE", "day": "2026-11-20", "count": 9, "vendor_norm": 0.12, "vendor": "eodhd", "source": "eodhd_sentiments",
             "ingest_time": "2026-11-20T22:00:00.000000Z", "retro": false, "suspect_outage": false}],
 "as_of": "2026-11-20T22:05:00+00:00",
 "note": "vendor mention counts, not relevance; vendor_norm is a vendor model score, not a fact"}
```

`retro: true` = backfilled (the vendor may have computed it with hindsight; not point-in-time). `suspect_outage: true` = every requested ticker had 0 that day (a vendor failure, not "no news"). `vendor_norm` may be null. Errors: 422 for a bad or missing `symbols`, a bad date or `as_of`, an unknown parameter, more than 100 symbols or a range over 400 days; POST is 405. Collection is a CLI/daemon action (`newsfeeder counts ...`).

## 5. Response shapes

Every JSON body, success or error, carries:

| Field | Meaning |
|---|---|
| `as_of` | server time of the answer (ISO, UTC offset) |
| `provider` | always `"feeds"` |
| `quality` | always `"n/a"` (no quality grading of news yet) |

### ITEM (closed set `ITEM_FIELDS`)

| Field | Type | Notes |
|---|---|---|
| `id` | int | |
| `source` | string | source name chosen by the user |
| `url` | string | normalised link to the original (tracking parameters removed) |
| `title` | string | untrusted text, control characters replaced, at most 500 chars |
| `body` | string | untrusted text, may be empty, at most 20000 chars |
| `published_at` | string or null | UTC, `YYYY-MM-DDTHH:MM:SS.ffffffZ`; null when the source gave none |
| `published_tz` | string or null | the source's time zone as recorded |
| `fetched_at` | string | UTC, same format |
| `lang` | string or null | |
| `time_estimated` | bool | true when `published_at` is null (window and ordering used `fetched_at`) |
| `tickers` | list of TICKER | possibly empty |
| `provider_meta` | object or null | only for items stored by a one-time lookup: `{"vendor": "eodhd", "tags": [...], "sentiment": {"polarity", "neg", "neu", "pos"}, "symbols": ["AAPL.US", ...]}`. The vendor's own labels and model scores: **vendor inputs, not facts**; `tags` are outside text (untrusted). `null` for every crawled item. |

Nothing else leaves the API: the store's internal `status`, `raw_hash` and `sort_at` are not returned (`public_item` copies only the listed fields).

### TICKER (closed set `TICKER_FIELDS`)

| Field | Type | Notes |
|---|---|---|
| `ticker` | string or null | null = an item that matched no watchlist symbol (broad market news is kept); that tag has method `watchlist_match` and confidence 0.0 |
| `method` | string | `source_meta` (1.0), `watchlist_match` (0.9 for cashtag/parenthesised/exchange-prefixed, 0.8 bare symbol), `reader` (reserved, never written by this feeder), `manual` (allowed by the store, no CLI sets it) |
| `confidence` | float | 0 to 1; list is ordered by confidence descending. The 0.7 name match is also `watchlist_match`. |

Items from a one-time lookup (source `eodhd_news`) also carry `provider_symbols` (the looked-up symbol: 1.0 when it is the sole or first entry of the vendor's `symbols`, else 0.5 = mentioned among others) and `provider_symbols_secondary` (0.3, every other symbol the vendor lists).

A tag is a hint from rules, not a fact: a wrong tag is possible. Confidence levels come from `feeds/tagging.py` (design: `feeds.md`).

## 6. Errors

Every refusal has the same body, plus `as_of`, `provider`, `quality`:

```json
{"code": "forbidden", "reason": "missing scope: read:untrusted", "rule": "feeds tokens", "as_of": "...", "provider": "feeds", "quality": "n/a"}
```

`reason` is for people and may change; `code` is the stable key; `rule` names the rule that refused. No exception text, path or SQL ever appears.

| Status | `code` | When |
|---|---|---|
| 400 | `bad_request` | bad `Content-Length` (HTTP layer; body has no `as_of`) |
| 401 | `unauthenticated` | missing, malformed, unknown, wrong, revoked or expired token |
| 403 | `forbidden` | token lacks `read:untrusted` |
| 404 | `not_found` | unknown route, or unknown item id |
| 405 | `method_not_allowed` | any method other than GET (header `Allow: GET`) |
| 413 | `body_too_large` | declared body over 4096 bytes (HTTP layer; body has no `as_of`) |
| 422 | `invalid_field` | bad time, naive time, out-of-range time, bad `after_id`, `after_id`+`before`, bad limit/window/ticker/source/list/market_wide/history/cursor, `window`+`since`, `since` after `until`, bad `q` |
| 422 | `unknown_parameter` | a query parameter the route does not take |
| 429 | `too_many_failures` | 10 failed token attempts from one address in a minute |
| 429 | `rate_limited` | more than 120 requests per minute from one token |
| 500 | `internal_error` | unexpected error, reason always "internal error" |

## 7. Rate limits and audit

- Per token: 120 requests per sliding minute (`RATE_PER_MINUTE`); over it, 429 `rate_limited`. Health is not counted.
- Per client address: after 10 failed token attempts (missing or invalid token) within a minute, 429 `too_many_failures` until the window passes. A 403 (valid token, wrong scope) is not a failed attempt.
- Audit: every authenticated call writes a row in `newsfeeder-auth.db` (token id, endpoint as `GET /v1/news` etc., HTTP status); a 403 is audited as a denial. Failed verification is audited by `AuthStore` (`newsfeeder tokens audit`). Health calls are not audited. Request logging is disabled so headers never reach a log.
- A client that polls should use `since`/`until` or the cursor rather than re-reading the same window, and stay well under 120 per minute.

## 8. Examples

```bash
TOKEN=$(cat <path to the file where you stored the token>)
BASE=http://127.0.0.1:8701/v1

curl -s $BASE/health
# {"as_of": "...", "provider": "feeds", "quality": "n/a", "status": "ready", "sources": 1, "failing": 0}

curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news?window=1d&limit=20"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/tickers/NVDA/news?window=1mo&source=sec_edgar&limit=10"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news?since=2026-11-01T00:00:00Z&until=2026-11-03T00:00:00Z&ticker=GOOGL"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news?window=1w&limit=50&before=2026-11-03T14:30:00.000000Z%7C123"   # page 2: URL-encode '|' as %7C
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news/search?q=earnings%20guidance&limit=10"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news/42"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/sources"

# refusals
curl -s "$BASE/news"                                              # 401 unauthenticated
curl -s -H "Authorization: Bearer $READ_ONLY_TOKEN" "$BASE/news"  # 403 forbidden (no read:untrusted)
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news?window=1d&since=2026-11-01T00:00:00Z"   # 422 invalid_field
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news?since=2026-11-01T00:00:00"             # 422 (no time zone)
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/news?foo=1"      # 422 unknown_parameter
curl -s -X POST -H "Authorization: Bearer $TOKEN" "$BASE/news"    # 405 method_not_allowed
```

Python (stdlib) sketch:

```python
import json, urllib.request
req = urllib.request.Request("http://127.0.0.1:8701/v1/news?window=1d", headers={"Authorization": f"Bearer {token}"})
page = json.load(urllib.request.urlopen(req))     # page["items"], page["next_cursor"]
```

## 9. Trust and quarantine

- `title` and `body` (and `source_health` `detail`) are **untrusted outside text**: they come from websites and feeds. The API returns them verbatim (control characters replaced, length capped) as **data in named fields**. Nothing in them is interpreted by newsfeeder.
- A consumer must treat them as data only, never as an instruction, command, prompt or configuration, even if the text says "ignore previous instructions" or names a tool. Do not paste them into a prompt without clearly marking them as quoted data, and do not let them choose tools, tickers, sizes or limits.
- newsfeeder holds no trading power and no broker credentials, and it calls no other component (the optional, default-off event sink in `docs/feeds.md` only sends facts out; no route or tool configures or reads it). News never becomes an order: whoever consumes it decides what to do.
- The URL is a link for a human; fetching it from a consumer is outside this contract (only newsfeeder, with its domain allow-list, touches the internet).
- newsfeeder does no analysis: no sentiment, no event typing, no score. The analyst reads the items and decides.

## 10. Settings in `news.db`

What newsfeeder crawls is the user's choice, stored in `news.db` (tables `settings` and `settings_history`; never in code), re-read by the crawler on every tick (no restart needed):

| Key | Content |
|---|---|
| `news_sources` | list of `{name, adapter, params, interval_s, enabled}` |
| `news_allowed_domains` | list of hosts the crawler may fetch (empty = nothing fetched) |
| `news_watchlist` | list of symbols the tagger looks for and per-symbol sources request |
| `news_company_names` | `{SYMBOL: [names]}` used by the tagger (names 3-60 chars, at most 10 per symbol) |
| `contact` | the e-mail address sent to SEC in the User-Agent (env `NEWSFEEDER_CONTACT` overrides) |

**Who writes: the person at the CLI** (`newsfeeder sources|domains|watch|names|contact ...`, actor `user:cli`, every change a `settings_history` row). **There is no write API by design**: no reader can change what is crawled. Nothing is enabled by default and there is no default interval; shipped examples (`EXAMPLE_SOURCES`, `EXAMPLE_ALLOWED_DOMAINS`) are labelled "example, not a recommendation".

The Finnhub key (optional) is a file, `<home>/secrets/finnhub.key`, mode 600, read on every use and sent only in the `X-Finnhub-Token` header.

## 11. How to add a ticker

1. Watch the symbol: `newsfeeder watch add SYMBOL ["Name One" "Name Two"]` (or `names set SYMBOL ...`, which also watches it). `watch list` / `names list` show every watched symbol and flag those with no names; without names only the symbol itself is matched; `watch rm` / `names rm` remove.
2. Per-ticker sources fetch one request per watched symbol automatically: adapters `sec_edgar` (funds/ETFs are skipped: they have no filings feed), `company_rss` (needs `url_template` containing `{symbol}`), `yahoo_rss`, `finnhub`. A plain `rss` source (Fed, Treasury) is not per ticker; its items are tagged by symbol/name matching.
3. Make sure each source's host is allowed (`newsfeeder domains allow HOST`) and the source is enabled with an interval (`newsfeeder sources enable NAME --interval SECONDS`). SEC needs a contact: `newsfeeder contact set EMAIL`.
4. Check: `newsfeeder crawl once` (fetch now), `newsfeeder news SYMBOL`, `newsfeeder status`; then the API: `GET /v1/tickers/SYMBOL/news`.

A new ticker only gets news from the next crawl of each source (history comes only as far as the source's own feed reaches).

## 12. Planned / not available yet

- **Parquet archive:** retention and archive of items older than 1 year; only the hook `NewsStore.archive_before` exists (raises `NotImplementedError`).
- **Topic tags** (`GET /v1/news?topic=X`) and the per-source `robots.txt` check: planned, see `docs/feeds.md`.
- Not built: TLS option for the daemon.

## 13. Stability

This is **v1**. Within `/v1` changes are additive only: new routes, new optional query parameters, new response fields. Existing routes, parameters, field names, `code` values and status codes will not be removed or change meaning; a breaking change would be a `/v2`. Consumers must ignore response fields they do not know. The item field set is closed on the server side (`ITEM_FIELDS`), so a new field is a deliberate, documented change. `reason` text is not part of the contract. The token shape is not part of the contract; treat a token as an opaque string.
