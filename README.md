# NewsFeeder

A standalone service for financial news: it crawls the sources you enable, stores every item (time, source, link,
tickers) in its own SQLite database and serves it over a small **read-only REST API** and, for agents, an **MCP server with a skill**.

**That is all it does.** No sentiment score, no analysis of financial data, no charts, no hourly or daily reviews, no
prices. The planned layout is three separate projects:

- **NewsFeeder** (this repo): financial news in, REST out.
- **[DataFeeder](https://github.com/FinnancialDaemon/DataFeeder)**: daily bars and quotes in, REST out (port 8703).
- **The agentic analyst**: reads both over REST and determines the score.

NewsFeeder imports nothing from the trading system (a test enforces it) and calls no other component, except the optional generic event sink (off by default: `newsfeeder sink set --url URL --token-file PATH`, see `docs/feeds.md`).

## Install and run

    ./install.sh              # .venv from the pinned lock files, MCP included (--no-mcp, --with-tests, --python PATH, --dry-run)
    ./setup.sh                # guided, re-runnable configuration; an empty answer skips a step, nothing is a default

`setup.sh` also runs without questions, for scripts and tests (details and every flag in `docs/install.md`):

    ./setup.sh --non-interactive --contact you@example.com --allow-domain www.federalreserve.gov \
        --enable-source fed_press:900 --watch NVDA:Nvidia --create-token --start --register-mcp

The same steps by hand, with the command line the scripts wrap:

    newsfeeder contact set you@example.com    # SEC refuses agents without a contact
    newsfeeder sources list                   # nothing is enabled by default; examples are listed
    newsfeeder domains allow www.federalreserve.gov
    newsfeeder sources enable fed_press --interval 900
    newsfeeder watch add NVDA Nvidia
    newsfeeder crawl once                     # fetch now
    newsfeeder start                          # background daemon on 127.0.0.1:8701
    newsfeeder tokens create analyst          # shown once; send it as a Bearer token
    curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8701/v1/news?window=1d&limit=20"

    # for an agent (read-only tools over the same API; see docs/mcp.md)
    newsfeeder tokens create mcp --file ~/.newsfeeder/secrets/mcp.token
    claude mcp add newsfeeder -- $PWD/.venv/bin/newsfeeder mcp

Tests: `./install.sh --with-tests && .venv/bin/pytest` (no network).

Options (also as env vars): `--home` / `NEWSFEEDER_HOME` (default `~/.newsfeeder`), `--instance` /
`NEWSFEEDER_INSTANCE` (default `default`), `--port` / `NEWSFEEDER_PORT` (default 8701; 8801 for instance `live`).
`python -m newsfeeder --instance paper --home DIR --port N` runs the daemon in the foreground.

## Optional PostgreSQL backend

SQLite (`news.db`) is the default and needs nothing. To use PostgreSQL instead (one backend per instance, never both):
`./install.sh --with-postgres`, then `newsfeeder db use postgres --dsn-stdin` (connection string on stdin, kept in
`<home>/secrets/`, mode 600, never printed) and optionally `newsfeeder db migrate --from sqlite --to postgres`.
See `docs/feeds.md` and `docs/install.md`.

## Docs
- `docs/install.md`: `install.sh` and `setup.sh` (flags, what each step does and never does, uninstall, MCP registration).
- `docs/feeds.md`: design, decisions, status, plan.
- `docs/feeds_api.md`: the REST contract for consumers (routes, fields, auth, errors, trust rules).
- `docs/mcp.md` and `skills/newsfeeder/SKILL.md`: the MCP server for agents and the skill that teaches reading it.
- `CLAUDE.md` (`AGENTS.md` points to it): rules and layout for coding agents working on this repo.
- `docs/history/`: the original design summaries from the trading project (they mention the old layout and a Reader that is no longer part of this project).

## Principles
Mechanism here, politics yours: which sources run, how often, which domains may be fetched and which symbols are
watched are your choices, stored in `news.db`; nothing is enabled by default. Outside text (titles, bodies) is data:
stored verbatim (control characters removed, length capped), returned only in named fields, never interpreted.
