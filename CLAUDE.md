# NewsFeeder

Standalone financial-news service: crawls the sources the user enables, stores items in its own PostgreSQL database (default; SQLite `news.db` is an explicit opt-in),
serves them over a **read-only REST API** (`/v1`, default port 8701) and to agents over an **MCP server and skill**
(`newsfeeder mcp`). It does nothing else: no sentiment, no scores, no prices, no analysis, no orders.

Siblings (separate repos, same shape and rules): `~/FinnancialDaemon/DataFeeder` (prices, port 8703) and the trading system
(`~/agentic_trading`, which runs this program as a process and never imports it: `bin/trading feeds ...`). Do not couple to them.

Read first: `README.md`, `docs/feeds.md` (design, decisions, status), `docs/feeds_api.md` (REST contract),
`docs/mcp.md` (MCP server and skill). If a doc and the code disagree, the code wins; fix the doc.

## Layout
- `src/newsfeeder/`: `api.py` (REST), `auth.py` (`nf_...` tokens, `newsfeeder-auth.db`), `crawler.py`, `sources.py`
  (adapters + fetcher + domain allow-list), `fetch.py`, `tagging.py` (rule-based tickers), `store.py` (`news.db`),
  `settings.py`, `lists.py` (named ticker lists, plain, CLI-managed), `lookup.py` (the one-time EODHD ticker lookup and its purge, CLI-only; see `docs/feeds.md`), `counts.py` (daily EODHD news mention counts of the list `news_intensity`: table `news_counts`, schedule in settings with no default, daemon job; read-only `GET /v1/counts`, MCP `get_counts`; `docs/feeds.md`), `sink.py` (the generic event sink and outbox drain), `cli.py`, `daemon.py`, `mcp_server.py` (agent tools), `config.py`, `clock.py`, `errors.py`.
  Optional Postgres backend: `dbconfig.py` (which backend, DSN secrecy, `open_store`), `pgdb.py` + `pgstore.py` (imported only when active), `migrate.py`, `dbcmd.py` (`newsfeeder db ...`).
- `install.sh` (venv from the lock files, idempotent, no sudo, `--dry-run`) and `setup.sh` (wizard over the CLI; `--non-interactive` for
  scripts; docs in `docs/install.md`) live at the repo root; tests in `tests/test_install_setup.py`.
- `skills/newsfeeder/SKILL.md`: how an agent should read the news (untrusted-text rules).
- `tests/`: pytest, no network (a guard blocks everything but loopback). `docs/history/`: old design summaries.

## Environment
- Python 3.12, always in `.venv` (never install into system Python): `./install.sh --with-tests` (see `docs/install.md`).
- Run tests with `.venv/bin/pytest` (fast, all offline). Dependencies are pinned (`psycopg` is installed by default by `./install.sh`, `--no-postgres` skips it, `--with-postgres` is a no-op; `requirements-postgres.lock`); ask before adding one and pin it
  in `pyproject.toml` and the lock files.
- Data lives outside the repo: `NEWSFEEDER_HOME` (default `~/.newsfeeder`), instance via `--instance`. Tests use a temp
  home; never point tests or experiments at a real home you care about. Secrets (tokens, `finnhub.key`) stay outside the repo.

## Rules (do not weaken without asking)
- **Standalone:** import nothing from the trading system or any other project (a test enforces it); call no other component. The one exception is the
  **generic event sink** (`sink.py`, `newsfeeder sink ...`): default OFF, set only at the CLI (a loopback http URL and a mode-600 token file),
  names no receiver and imports none (a test enforces it). It only sends facts (ids, times, URLs, symbols; never a title, body or any outside
  text) from a local `outbox` table written in the item's own transaction; the token never appears in a DB, log, error, argv or output;
  a drain failure never blocks crawling; the outbox is capped (10,000, newest dropped, count shown). No route or MCP tool touches it.
- **One-time lookup (`lookup.py`):** `newsfeeder lookup SYMBOL` is one explicit CLI retrieval, never a source, schedule or route (REST/MCP only list its log). `lookup purge` is the single explicit exception to "no deletion of news" and touches only source `eodhd_news`. Vendor `tags`/`sentiment` live in `items.provider_meta` as vendor inputs, never facts.
- **Read-only API:** no write route, ever. What is crawled (sources, domains, watchlist, names, contact) is changed only by
  the person at the CLI and is stored in `news.db`, never as constants in code. Nothing is enabled by default; shipped
  examples are labelled "example, not a recommendation".
- **Outside text is data:** titles, bodies and source-health details are stored verbatim (control characters removed,
  length capped), returned only in named fields, never interpreted, and marked `untrusted` by the MCP server.
- **Mechanism vs politics:** this repo provides mechanism; the user decides which sources, intervals, domains and symbols.
- **Crawler stays deterministic:** no LLM in the storing path. Tickers are tagged by rules and are hints, not facts.
- **MCP:** every tool is one GET route; a test requires a tool or a written reason per REST route. Never add a tool that
  writes, handles tokens or changes settings. The token never appears in a result, error or log.
- The `mcp` package is an optional extra; the core must run (and its tests pass) without importing it.
- **Scripts:** `install.sh` never uses system pip or sudo; `setup.sh` only calls the `newsfeeder` CLI (no direct DB or network access), validates
  all input before the first change, adopts no default (empty answer or missing flag = skip), never prints a token and never overwrites a token file.
- **Storage:** PostgreSQL is the default backend (since 2026-11-16): a new instance with no connection string fails with a message saying how to set it, never falls back to SQLite silently. SQLite stays an explicit opt-in (`newsfeeder db use sqlite`), is what the fast unit tests use (conftest sets `NEWSFEEDER_DB_URL=sqlite`), and an existing instance that already has a `news.db` and no choice file keeps working as SQLite (migrate with `db migrate --from sqlite --to postgres`). One backend active at a time (`<instance>/backend.json`, or `NEWSFEEDER_DB_URL`).
  The core runs and its tests pass without `psycopg`. The DSN lives only in `<home>/secrets/postgres-<instance>.dsn` (mode 600) or the
  environment: never in a database, repo, log, error, argv or script output. One writer per Postgres schema (advisory lock). Every store
  feature (search, lists, tagging, export/import, tokens) must behave identically on both; shared tests run on both.
  Postgres tests need `NEWSFEEDER_TEST_PG_DSN` (local server, throwaway schemas) and skip otherwise.
- **Market clock** (`market.py`, `newsfeeder market ...`): pure phase function; user state in `news.db` settings (`market.tz`, `market.open`, `market.close`, `market.lead_minutes`, `market.offhours_interval_s`, `market.holidays`, same names as the DataFeeder; holiday entries `{day, kind, close, name}`; old `market_*` keys are read as a fallback); shipped values are labelled examples. News is never paused: off hours only slow sources (never faster than their own interval).
- **Contact is not set by default, on purpose** (SEC needs a real address and the program must not invent one): the user sets it with `newsfeeder contact set EMAIL`.
- **Token CLI convention (v2.1):** `tokens rotate NAME [--grace D] [--file PATH]` writes the new secret only to PATH and prints only the path; `tokens create NAME --ttl 30d --file PATH` follows the same path rules. `tokens audit --user NAME --json` lists the tokens named `NAME.<service>` (status, expiry, calls, last use), never a secret or hash; it goes only with `--json`, never with `--failed`/`--limit` (exit 2). Without the new flags everything behaves as before.
  Path rules: empty path, `..` and a symlinked ancestor at any depth are refused; the file must be new (O_EXCL, O_NOFOLLOW, mode 600, fsynced); missing parents are created one at a time at 0700. Cleanup: the file is unlinked only if this call created it and the token change is known not to have committed; if the commit outcome is unknown the file is kept and a line says so.
  Transaction status: `rotate --file` writes inside the rotation transaction (a failed write commits nothing). `create --file` does not: the token commits first and the file is written after, so a failed write leaves the token and removes the file (making `create` transactional needs a `deliver` hook on `AuthStore.create`, not built).
- Keep `docs/feeds_api.md` in sync with `api.py`; every change ships with tests.

## Working style
Short, decision-oriented answers with a recommended option; say what was not verified. Do not commit or push unless asked.
