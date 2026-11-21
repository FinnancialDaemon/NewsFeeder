# newsfeeder: news crawl, store and read-only API (design note)

Contract for other components (routes, fields, auth, errors, trust rules): **`docs/feeds_api.md`**.

History: designed and built 2026-11-03/04 inside the trading system as its "feeds" daemon (steps 1-2 plus the example
sources of 2026-11-04), then moved here on 2026-11-04 as a standalone project. Copies of the original summaries are in
`docs/history/` (they mention the old layout and the Reader, which is no longer part of this project).

## Scope (decision 2026-11-04)
newsfeeder **only gets financial news**: it crawls configured sources, stores every item with times, source, link and
tickers, and serves them over a read-only REST API. That is all.

Out of scope, by decision: sentiment scores, event typing, a "Reader" model (FinBERT or any LLM), analysis of financial
data, charts, hourly or daily reviews, prices and bars, and anything that decides or places an order. Those belong to
other projects:

- the separate **DataFeeder** project (`~/FinnancialDaemon/DataFeeder`, built 2026-11-04: bars and quotes, REST on port 8703; IBKR, OpenBB and fundamentals are future providers there);
- the **agentic analyst**, which takes the data from both feeders and determines the score.

```
  news sources --> newsfeeder (news.db, REST :8701) --\
                                                       >--> agentic analyst --> score / proposals
  prices (Cboe, ...) --> DataFeeder (market.db, REST :8703) ---/
```

## Standalone decisions (2026-11-04)
- **No dependency on the trading system.** newsfeeder imports nothing from `trading` (a test enforces it) and calls
  no other component (one exception, the default-off generic event sink below). It has its own small token store (`newsfeeder-auth.db`), clock and errors.
- **Settings live in `news.db`** (tables `settings` and `settings_history`), not in the trading system's `ledger.db`.
  This is an exception to the trading project's "state in ledger.db" rule and the reason for it: the daemon must run
  without the trading engine's database. They are still user state, never constants in code.
- **Fetch helpers are copied, not shared**: symbol check, contact and User-Agent, the SEC Atom parser, retry and size
  limits are a cut-down copy of what the trading system's price providers had (`fetch.py`). The price and quote code
  did not come along.
- **`news.db` layout stays compatible** with the trading system's encrypted Drive snapshot, which treats it as an
  opaque file and checks `PRAGMA integrity_check`, the tables `items`, `item_tickers`, `facts`, `items_fts`,
  `source_health` and a readable FTS index. `facts` is kept empty and unused for that reason only. A test checks it.
- **Same ports and routes**: 8701 (8801 for instance `live`), the `/v1` contract unchanged (`docs/feeds_api.md`).
  Token shape changed (`nf_...`) and tokens are made with `newsfeeder tokens create`.
- Mechanism vs politics holds: the crawler, parser, dedupe, tagger, store and API are mechanism that works for any
  choice; which sources run, how often, which domains are allowed, which symbols and names are watched are the
  user's (in `news.db`). Nothing is enabled by default; shipped examples are labelled "example, not a recommendation".

## Storage: `news.db` (SQLite, WAL, FTS5), own file
Chosen over Postgres (server, portability), DuckDB/Parquet (bulk analysis, not small inserts) and a vector DB
(semantic search is a later add-on). 10k items/day is about 3.6M rows/year, comfortable.

Tables (UTC timestamps, source time zone kept):
- `items`: `id`, `source`, `url` (UNIQUE, normalised), `title`, `body` (raw text or excerpt), `published_at`, `published_tz`, `fetched_at`, `sort_at`, `raw_hash`, `lang`, `status` (new, tagged).
- `item_tickers`: `item_id`, `ticker`, `method` (source_meta | watchlist_match | manual; `reader` is reserved and never written here), `confidence`. One story, many tickers; "no ticker" items get a single row with ticker NULL so broad market news is kept.
- `items_fts`: FTS5 over title and body. `source_health`: per-source last result and consecutive failures.
- `settings`, `settings_history`: the user's choices and their change log.
- `lists(name PK, description, created_at)`, `list_members(list, symbol, added_at, removed_at)`, `lists_history`: named ticker lists (see Ticker lists).
- `facts`: empty, unused (compatibility, see above).
- Raw text is kept with `raw_hash` so any row can be audited.

## Optional PostgreSQL backend (decision 2026-11-08; `dbconfig.py`, `pgdb.py`, `pgstore.py`, `migrate.py`, `dbcmd.py`)
- **One backend per instance, never both.** PostgreSQL (plain, no extension) is the default since 2026-11-16: no connection string means an error that says how to set one, never a silent SQLite. SQLite is an explicit opt-in; an instance with an existing `news.db` and no choice file stays SQLite. The choice is made with `newsfeeder db use
  sqlite|postgres`, which writes `<instance>/backend.json` (outside any database). `NEWSFEEDER_DB_URL` (`postgresql://...` or `sqlite`)
  overrides it, for tests and containers. It takes effect at the next daemon/API/MCP start.
- **Extra, not core:** `psycopg[binary]` 3 and `psycopg-pool`, pinned in `pyproject.toml` (`[postgres]`) and `requirements-postgres.lock`;
  `./install.sh --with-postgres`. The core and its tests import neither (a test enforces it).
- **Connection string:** `<home>/secrets/postgres-<instance>.dsn`, mode 600 (a looser file is refused), or `NEWSFEEDER_DB_URL`. It is read
  from stdin or a file (`--dsn-stdin`, `--dsn-file`), never from argv, and never printed, logged or stored in a database; errors are scrubbed.
- **Layout:** schema `newsfeeder_<instance>`, the same tables and columns as SQLite with Postgres types; text keys use `COLLATE "C"` so
  ordering matches SQLite. **Tokens and audit** live in the same schema (no `newsfeeder-auth.db` on this backend).
- **Single writer:** the daemon and `crawl once` take a Postgres advisory lock (per schema); a second writer refuses to start. Readers (API,
  CLI) use a connection pool.
- **Search is per backend** and returns the same items in the same order (`sort_at` desc, `id` desc): SQLite FTS5 (`items_fts`) versus
  Postgres `tsvector` (`simple` configuration) with a GIN index. Words are AND-ed. Known difference: SQLite's tokenizer folds diacritics
  (unicode61), Postgres `simple` does not.
- **Migration:** `newsfeeder db migrate --from sqlite --to postgres` (or the reverse) copies items, item_tickers, settings and history,
  lists, members and history, source_health, tokens and audit, verifies row counts in one transaction and leaves the source untouched; a
  non-empty target is refused unless `--replace-target`. The search index is rebuilt on import. Token secrets are copied as stored hashes.
- **Tests:** the shared store, lists, tagging and API suites run on both backends; Postgres tests need `NEWSFEEDER_TEST_PG_DSN` (a local
  server, throwaway schemas) and skip otherwise.

## Event sink and outbox (built 2026-11-10; step 6 of EventHub's build order, NewsFeeder half: `sink.py`)
A generic way to say "something new happened" to one local receiver. NewsFeeder knows no receiver by name and imports none; the receiver
contract is `POST <url>/events` with `{"events": [fact, ...]}` (at most 100) and a bearer token (200 = stored or already known), `GET <url>/health`.
- **Settings, CLI only, default OFF:** `newsfeeder sink set --url U --token-file P`, `sink off [--discard]`, `sink status` (no secrets),
  `sink test` (one health request; no token sent, nothing published). Stored in `news.db` as `sink.url` and `sink.token_file` (a path, not a secret).
  The URL is plain http, loopback only (127.0.0.0/8, `::1`, `localhost`), explicit port, short path (the API base, e.g. `/v1`), no user info/query/fragment;
  it is validated again at every send. The token file must be a regular file, mode 600; its content is read at send time and never stored, printed,
  logged or put in an error (errors and `last error` use a fixed vocabulary: `unreachable`, `timeout`, `http_503`, `refused_422`, `token_unreadable`, `bad_url`).
  No proxy, no redirects. Same CLI and rules as DataFeeder's sink.
- **Outbox** (`outbox`, `outbox_state` in the same store, SQLite and PostgreSQL, copied by `db migrate`): the facts of an item join the transaction that stores
  the item and its ticker tags (`add_item(..., tags=)`), the `source_stale` fact joins the `source_health` write. Nothing is queued while the sink is off;
  items stored before it was set are not back-filled. A fact for a duplicate item is never queued twice (`UNIQUE (kind, subject, ref)`).
- **Facts** (keys exactly as the receiver's registry declares them; every string at most 512, no control characters; ids, times, URLs, symbols only):
  `news_item` {item_id, source, url, time_estimated} with `ref` = item id, `event_time` = published time else fetch time (`time_estimated` says which);
  `filing` {accession, form, url} with `ref` = accession, for items of the `sec_edgar` adapter whose accession (from the filing URL) and form (the feed's
  category term, strict pattern) are both present; a filing item publishes `filing` instead of `news_item`; without an accession it falls back to `news_item`;
  `source_stale` {provider, last_ok} with subject = the source name, once when a source goes from working (or never seen) to failing, `ref` = `<source>@<last_ok>`.
  An url longer than 512 characters is sent as `""` (the item id still names it), never truncated. **Never** a title, body, summary or health detail: outside text stays here.
- **Subject** = the tagged ticker. Tickers are hints from rules, not facts: an item with several tickers publishes one fact per distinct ticker (same `ref`,
  different subject), one with none publishes a single fact with an empty subject (the receiver's watch filter will count it unwatched). The receiver, not this
  feeder, decides what is watched; the feeder never looks at a watch list.
- **Drain** (a daemon thread, idle when off): oldest first, batches of at most 100, deleted only after a 2xx; network error, 401, 429, 5xx keep the rows and back off
  1 s doubling to 300 s (jitter). A 400/413/422 on a batch (403 is retryable: rows kept, backoff; after 20 refusals in a row the drainer parks and deletes nothing more) is bisected to the single fact the receiver refuses; that fact is deleted and counted as `rejected`
  (so a disabled kind or a wrongly bound token drops facts visibly rather than blocking the rest). HTTP happens outside the store lock, with a 5 s timeout.
- **Bound:** the outbox holds at most 10,000 rows; beyond the cap new facts are dropped (the newest; older ones are kept) and counted in `dropped`, visible in `sink status`.
  The items themselves are never affected.

## Daily news counts (built 2026-11-20: `counts.py`)
Daily mention counts per ticker from EODHD `GET https://eodhd.com/api/sentiments?s=XLE.US,XLK.US&from=&to=&fmt=json&api_token=...` (answer: `{"XLE.US": [{"date", "count", "normalized"}, ...]}`, newest first, one row per day). Design: trading repo `design_docs/news_intensity.md`. Counts are **mention volume, not relevance**; `normalized` is stored as `vendor_norm`, a vendor model score, never a fact.
- **Table `news_counts`** (both backends; in `migrate`'s table list; created on an old file; the snapshot check tables are unchanged): append-only versions `(id, symbol, day, count, vendor_norm, source 'eodhd_sentiments', ingest_time, retro, suspect_outage)`. A new row only when the count or `vendor_norm` differs from the latest stored version of that (symbol, day). Point-in-time read: latest version per (symbol, day) with `ingest_time <= as_of` (`store.counts_asof`). A ticker missing from an answer stays missing (never stored as 0).
- **Symbol set (user politics):** the existing list named `news_intensity` (`lists create news_intensity`, `lists add ...`); only its active members are collected by the job. Members the US endpoint cannot serve (indices, futures, `VOD.LSE`) are skipped and reported. `lookup` never adds to the list.
- **Collection:** `counts collect` (last 14 days, `retro=0`; what the schedule calls), `counts backfill --days N [SYMBOL...]` (`retro=1`, `ingest_time` = our fetch time, so visibly not point-in-time; idempotent). Batches of at most 50 tickers per request. A run is all-or-nothing: a malformed answer anywhere stores nothing. `suspect_outage=1` on a day when EVERY requested ticker had count 0 (needs at least 2 requested tickers).
- **Schedule (no default; nothing runs until set):** `counts schedule set --at HH:MM --tz ZONE --weekdays mon-fri | show | clear`, stored in settings `counts.schedule` (example, not a recommendation: `--at 20:30 --tz America/New_York --weekdays mon-fri`). The daemon calls `CountsJob.tick` after each crawl tick: due = on a weekday, at or after the time (in the zone), and not already run for that local day (`counts.last_run_day` in settings, so a restart neither reruns nor, on the same day, misses). The day is marked before the run: a failure is logged and recorded in `source_health` (source `eodhd_counts`), is not retried the same day (the next run's 14-day window recovers it) and never stops the news crawl.
- **Setup:** same as the lookup: token `<home>/secrets/eodhd.token` (mode 600), `newsfeeder domains allow eodhd.com` (the error names it), 401/402/403 give a subscription hint, the token never appears in output, log, error or repr.
- **Interfaces:** `newsfeeder counts ...`, `GET /v1/counts` (read only), MCP `get_counts`. No write route.

## One-time ticker lookup (built 2026-11-20: `lookup.py`)
`newsfeeder lookup SYMBOL [--limit N]` is ONE explicit retrieval of one ticker's news from EODHD (`GET https://eodhd.com/api/news?s=AAPL.US&limit=N&fmt=json&api_token=...`), written into the database. It is **not a source**: no subscription, no periodic collection, no list, level, watch entry or schedule is created; the adapter is not in `sources.ADAPTERS`; nothing in the crawler or API imports `lookup.py` (the daemon imports it only for `read_token`, shared with the counts job; it never runs a lookup). The crawler plan is unchanged by a lookup.
- **Setup (user politics, never automatic):** token in `<home>/secrets/eodhd.token` (mode 600; a file open to others is refused); allow the host once with `newsfeeder domains allow eodhd.com` (a lookup never adds it; without it the error names this command). The token goes only into the request params (`Request.params` is excluded from repr), never into a log, error, stored URL or output.
- **Input:** `AAPL` -> `AAPL.US`; class shares `BRK.B` / `BRK-B` -> `BRK-B.US` (stored as `BRK-B`); futures-style, index, exchange-suffixed or invalid symbols are refused; `--limit` 1-100 (default 50). All input is checked before the token is read or anything is sent. One request = about 5 EODHD API calls (paid plan, 100,000 a day).
- **Storage:** items go through the same `add_item` as crawled ones (source `eodhd_news`, dedupe on URL, FTS, outbox facts when a sink is set, the rule-based tagger with the user's watchlist). Because tags exist the item's status becomes `tagged`, as for crawled items.
- **Tagging:** EODHD's `symbols` lists every ticker an article mentions, so the looked-up symbol is `provider_symbols` 1.0 only when it is the sole or first entry, else 0.5; every other listed symbol is `provider_symbols_secondary` 0.3 (`.US` stripped, other exchanges kept as given).
- **Vendor inputs:** the vendor's `tags` and `sentiment` (and `symbols`) are stored in the nullable column `items.provider_meta` (JSON, `vendor: "eodhd"`) and exposed as `provider_meta` in the item payload. They are a vendor model's output, not facts; `facts` stays empty and scoring is the analyst's job. An older `news.db` gains the column on open (SQLite `ALTER TABLE`; Postgres `ADD COLUMN IF NOT EXISTS`); the snapshot check's original tables and columns are unchanged.
- **Log:** table `adhoc_lookups` (symbol, looked_up_at, provider, items_fetched, items_new, requests; append-only; both backends; `newsfeeder lookup list`, `GET /v1/lookup`, MCP `list_lookups`). A failed lookup (no data came back) logs nothing; an empty list is logged as 0 items.
- **Errors:** HTTP 401/402/403 say the token may be wrong or the subscription lapsed; a payload that is not a JSON list is refused whole (nothing stored); a malformed item inside a list is refused alone and counted as `refused`.
- **Purge (the ONLY deletion of news, an explicit exception to "nothing here deletes news"):** `newsfeeder lookup purge SYMBOL... [--dry-run|--yes]` (dry run by default, `--yes` deletes). It removes only items of source `eodhd_news` tagged (`provider_symbols`, confidence >= 0.5) to the given symbols and to no other ticker at confidence >= 0.5 by any method (so an item another lookup or a watchlist rule also claims stays), plus their tags, search rows and pending outbox facts. Items of any other source are never touched. A real purge writes one `lists_history` row (subject `lookup-purge:SYMBOLS`). Facts already delivered to a sink cannot be recalled.
- **Interfaces:** CLI (above). REST has no lookup write route (the API stays read-only; a POST would break that rule), only `GET /v1/lookup`. MCP has only `list_lookups`.

## Retention
Keep 1 year in `news.db`, then archive older rows to Parquet. **Archive is not built.** Only the hook exists:
`NewsStore.archive_before(cutoff)` raises `NotImplementedError`. The cut-off will be a user setting; no constant exists.

## Snapshot and backup
The trading system's sync snapshots `news.db` as an opaque file with the SQLite backup API while the daemon keeps
writing (WAL), so newsfeeder needs no hook for it; its restore refuses while the daemon runs. Stop newsfeeder before a
restore. newsfeeder has no backup of its own.

## Crawl (built: `crawler.py`)
A `Crawler` ticks once a second inside the daemon; a source runs when due (interval from the user, +0-10% jitter). Each tick re-reads sources, watchlist and company names from `news.db`, so a CLI change needs no restart. One failing request or source never stops the others; a source that fails entirely backs off (interval x 2^n, capped at 24 h); partial failures keep the normal schedule. Dedupe: normalised URL (tracking parameters, fragment, default port, trailing slash removed), then title + source + published time. Conditional GET (ETag / Last-Modified) is kept in memory only. `HttpFetcher` (`sources.py`): domain allow-list, no redirects followed (they would bypass the list), User-Agent with the contact setting, retries with backoff and Retry-After, size cap, per-host pacing (SEC at most 10 requests/s). Per-source health goes to `source_health` and `GET /v1/health`.

### Sources
Adapters (`sources.ADAPTERS`): `rss`, `atom` (one Atom 1.0 feed, e.g. SEC current filings, BLS), `company_rss` (URL template with `{symbol}`), `sec_edgar`, `yahoo_rss`, `finnhub`. `sec_edgar` takes `count` (default 20; the SEC answers HTTP 400 to anything but a multiple of 10, so other values are rounded up, cap 100). Example sources are chosen at install time with `setup.sh --enable-sources` or its numbered menu (docs/install.md); nothing is enabled until the user runs `newsfeeder sources enable NAME --interval SECONDS` (no default interval).
- Core to adopt first: SEC EDGAR filings, Fed and Treasury press RSS, company investor-relations RSS (the user supplies the URL template).
- Optional, off by default, shipped as examples only: Yahoo per-ticker RSS and Finnhub company news. Finnhub key: file `<home>/secrets/finnhub.key` (mode 600), read on every use, sent only in the `X-Finnhub-Token` header.
- The shipped list `EXAMPLE_SOURCES` and `EXAMPLE_ALLOWED_DOMAINS` is labelled "example, not a recommendation".
- Settings keys in `news.db`: `news_sources`, `news_allowed_domains`, `news_watchlist`, `news_company_names`, `contact`. The domain list is empty until the user allows hosts.

## Ticker tagging (built: `tagging.py`, rule-based, no model)
Evidence in order, each tag with `method` and `confidence`: source metadata (SEC symbol or the symbol of a per-ticker request; `source_meta`, 1.0); cashtag, `(NVDA)` or exchange-prefixed symbol (`watchlist_match`, 0.9); bare upper-case symbol (0.8, only for symbols of 3+ letters and when the title is not all caps); company name from `news_company_names` (0.7, name of 3+ characters, word boundary). Items that match nothing get one row with ticker NULL. Method `manual` is allowed by the store; no CLI sets it yet. Tagging is metadata about the article (which instrument it mentions), not analysis, so it stays in scope.

## Ticker lists (built 2026-11-05: `lists.py`)
Decision 2026-11-05: the user groups tickers in **named plain lists** (`favorites`, `portfolios`, `semis`, `energy`, ...). **No levels** here (the DataFeeder has levels because it has data kinds and rates; news has none).
- A ticker may be in several lists. The **watched set** (tagger and per-ticker feeds `company_rss`, `yahoo_rss`, `finnhub`, `sec_edgar`) is the union of the legacy `news_watchlist` setting and the active members of every list, each symbol once: it is tagged once and fetched once however many lists hold it. Company names (`names`) are per symbol and apply to every holder.
- The legacy flat watchlist keeps working (`watch ...`) and shows as the reserved read-only list `default`. `lists adopt-watch NAME` moves it into a real list (manual; running it again moves nothing).
- Names: `^[a-z][a-z0-9_-]{0,31}$`; symbols pass the same check as `watch`. Removing a member sets `removed_at` and keeps the row; removing a list soft-removes its members; neither deletes stored news. Every change is a `lists_history` row (actor, reason, old and new value). Renaming moves the members and their history.
- CLI only manages: `lists list|show NAME [--history]|create NAME [--description T]|rm NAME|rename OLD NEW|add NAME SYM...|remove NAME SYM...|adopt-watch NAME|export NAME|import NAME [FILE|-]`. `export` prints one symbol per line; `import` accepts that format (comments with `#`), validates every symbol before the first change (all-or-nothing) and creates the list if missing, so a list can be copied to another feeder by hand (the DataFeeder has the same two commands).
- REST and MCP only read: `GET /v1/lists`, `GET /v1/lists/{name}?history=`; `GET /v1/news` and the ticker route take `list=NAME` (items tagged with a **current** member; a removed ticker no longer matches). CLI: `news --list NAME`.
- Market-wide items (ticker NULL: Fed, Treasury, SEC, ECB notices) stay stored and are filterable: `GET /v1/news?market_wide=true` (`news --market-wide`). Which such sources run is the user's choice; none is enabled by default and none was enabled by this change.
- `news.db` stays snapshot-compatible: the tables are `CREATE IF NOT EXISTS`, an older file gains them on open.

## REST API v1 (built, read-only: `api.py`)
Stdlib HTTP server on 127.0.0.1. Every route is GET; anything else is 405.
- `GET /v1/news?since=ISO&until=ISO&window=1m|1h|1d|1w|1mo|1y&ticker=X&source=S&list=NAME&market_wide=true|false&limit=N&before=CURSOR`: newest first. `since` and `window` are exclusive; `since` and `until` are inclusive; `limit` 1-200 in the API (the store allows 500); the cursor is `sort_at|id` (opaque to clients).
- `GET /v1/news/search?q=...&limit=N` (FTS5; every word is quoted, so user text is never FTS syntax), `GET /v1/news/{id}`, `GET /v1/tickers/{symbol}/news`, `GET /v1/sources`, `GET /v1/lists`, `GET /v1/lists/{name}`, `GET /v1/health` (public).
- Items return a closed field set (see `feeds_api.md`). Windows: 1mo = 30 days, 1y = 365 days. The cut-off uses `published_at`, falling back to `fetched_at` with `time_estimated: true`.
- Refusals are `{code, reason, rule}`; responses carry `as_of`, `provider`, `quality`; authenticated calls are audited; failed-token attempts are throttled; a bind beyond loopback is refused without TLS.
- Scope: only `read:untrusted` tokens are served (raw title and body).

## CLI and daemon (built: `cli.py`, `daemon.py`)
`newsfeeder [--home DIR] [--instance NAME] [--port N] COMMAND`: `run` (default), `start`, `stop`, `sources list|enable|disable`, `domains list|allow|deny`, `watch list|add|rm`, `lists ...`, `names list|set|rm`, `contact show|set`, `crawl once`, `lookup SYMBOL|list|purge SYMBOL...`, `counts backfill|collect|show|schedule ...`, `news`, `status`, `tokens create|list|revoke|rotate|audit`. Every setting command writes `news.db` directly (no token needed: the CLI is run by the owner of the machine); the daemon picks the change up on its next tick. `market show|set`, `market holidays list|examples|add DATE --kind closed|early [--close HH:MM] [--name]|rm DATE|reset` (market clock: `market.tz`, `market.open`, `market.close`, `market.lead_minutes`, `market.offhours_interval_s`, `market.holidays` with entries `{day, kind, close, name}`, same as the DataFeeder; old `market_*` keys are read as fallback; the crawler never pauses, off hours it only slows to the off-hours interval, never faster than a source's own, and re-evaluates the interval at each phase change). `status` shows the phase and warns while no contact is set (not set by default, on purpose) (SEC refuses agents without one).

The daemon is one process: the API server thread plus a crawler thread sharing one `NewsStore` (lock-guarded connection). It exits 1 if `news.db` cannot be opened or the port is taken; SIGTERM/SIGINT stop it cleanly; a pidfile prevents a second daemon per instance.

## MCP server and skill (built 2026-11-04: `mcp_server.py`, `skills/newsfeeder/`)
`newsfeeder mcp` serves nine read-only tools (one per REST GET route) on stdio for any agent; text fields are marked untrusted; optional extra `[mcp]`. Details: `docs/mcp.md`.

## Safety properties (tested)
No route writes anything; no module imports the trading system; a duplicate URL is stored once; one failing source does not stop the others; the window filter is exact at the boundaries; nothing is fetched until a source is enabled; the API returns only the closed field set; the token store never holds or logs a secret; `news.db` passes the trading snapshot checks.

## Plan: news beyond stocks and ETFs (decision 2026-11-04)

Goal: know more about bonds, funds, FX, commodities and crypto through **news only** (numbers such as yields and NAVs belong to the DataFeeder). Which feeds are enabled, which topics exist and their keywords are user state in `news.db`; shipped lists are labelled "example, not a recommendation".

### Live source check (2026-11-04, real fetcher + real RSS adapter)
Verified live and ingested without errors, every item with a time: `fed_monetary` (15), `ecb_press` (15), `sec_press` (25), `cnbc_bonds` (30; mostly equity-mover headlines, check the mix), `marketwatch_bulletins` (10), `fxstreet` (30), `oilprice` (15), `cointelegraph` (30). They are in `EXAMPLE_SOURCES` / `EXAMPLE_ALLOWED_DOMAINS` (not enabled by default). `fed_press` works (one unexplained 404 in the first run, 200 on every retry). **Not working:** `treasury_press` (timeout twice, still unverified), TreasuryDirect (406), BIS/IMF (404), Vanguard/iShares (no feed), Morningstar/DailyFX (403), Banxico/NY Fed/St. Louis Fed (HTML, no RSS), EIA (non-standard format), CoinDesk and FRED blog (301/308: the fetcher does not follow redirects by design; would need the final URL). Yahoo per-symbol feed works but is stale for thin funds. Funds and bonds have almost no direct feeds: coverage comes from macro/rates feeds plus topic tags. **Not re-verified after the move** (the move was tested with fixtures and a local daemon only).

### Work items (order, none built yet)
1. **Topic tags.** New table `item_topics(item_id, topic, method, confidence)`, not pseudo-tickers in `item_tickers` (they would leak into ticker queries). Setting `news_topics` in `news.db`: `{topic: [keywords]}`, empty by default; an example set (rates, credit, inflation, fx, commodities, crypto, funds) labelled example. Keyword match on title/body with word boundaries, method `keyword`, for items with and without tickers. API: `GET /v1/news?topic=X`, topics in the item field set; CLI `topics list|set|rm` mirroring `names`. A topic is a subject label by keyword rule, not an interpretation of the text.
2. **`robots.txt` check in `HttpFetcher`**: per-host cache, a disallowed path is skipped and counted in `source_health`, never an error that backs the source off. Setting `news_respect_robots` (user-owned). Tests with a fake robots file.
3. **`lang` detection** on stored items to fill the `lang` column (rule-based, no model).
4. **Source self-test** `newsfeeder sources check NAME`: fetch once, parse, report items, items without time, newest age, so a new feed is validated before enabling.
5. **Optional full-text step (not now).** Fundus (MIT, per-publisher parsers) only for items the user flags, and only where it has a parser; bodies go through the same cleaning and length cap. Coverage of finance publishers is thin.
6. Retention and Parquet archive (the hook exists).
7. Set the Finnhub key from the CLI (today the file is created by hand).

### Reviewed, not adopted
- **FinDB** (MeridianAlgo, MIT): daily scraper of 14 broad feeds with full text and TextBlob sentiment. Breaks the scope (sentiment, cloud dataset); ideas taken: quality gate for fetched bodies, validate a feed before adding (item 4); Google News RSS gives redirect stubs (do not use).
- **Fundus** (flairNLP, MIT): see items 2 and 5.
- FinBERT and any Reader: out of scope for this project (the analyst's business).

## Not done / not verified
- Event sink: tested against a fake loopback receiver and one run against the real EventHub daemon (temp home, free port); the PostgreSQL outbox test needs `NEWSFEEDER_TEST_PG_DSN` and was not run; not run under load or for days; `sink test` does not prove the token (it sends none).
- No real network was exercised after the move; sources were verified live on 2026-11-04 before it (see above).
- The Fed and Treasury RSS URLs, the Yahoo URL and the Finnhub response shape are tested against fixtures only, apart from the live check above.
- Minting a token and reading the API from another process was exercised locally (`newsfeeder start`, `tokens create`, `curl`), not from a real consumer.
