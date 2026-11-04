# NewsFeeder

A standalone service for financial news: it crawls the sources you enable, stores every item (time, source, link,
tickers) in its own SQLite database and serves it over a small **read-only REST API** and, for agents, an **MCP server with a skill**.

**That is all it does.** No sentiment score, no analysis of financial data, no charts, no hourly or daily reviews, no
prices. The planned layout is three separate projects:

- **NewsFeeder** (this repo): financial news in, REST out.
- **A financial data feeder** (future repo): IBKR, OpenBB and the like.
- **The agentic analyst**: reads both over REST and determines the score.

NewsFeeder imports nothing from the trading system (a test enforces it) and calls no other component.

## Install and run

    python3.12 -m venv .venv
    .venv/bin/pip install -r requirements.lock && .venv/bin/pip install -e .
    .venv/bin/pip install -r requirements-mcp.lock && .venv/bin/pip install -e '.[mcp]'   # optional: the agent tools
    .venv/bin/pip install -e '.[test]' && .venv/bin/pytest    # tests, no network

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

Options (also as env vars): `--home` / `NEWSFEEDER_HOME` (default `~/.newsfeeder`), `--instance` /
`NEWSFEEDER_INSTANCE` (default `default`), `--port` / `NEWSFEEDER_PORT` (default 8701; 8801 for instance `live`).
`python -m newsfeeder --instance paper --home DIR --port N` runs the daemon in the foreground.

## Docs
- `docs/feeds.md`: design, decisions, status, plan.
- `docs/feeds_api.md`: the REST contract for consumers (routes, fields, auth, errors, trust rules).
- `docs/mcp.md` and `skills/newsfeeder/SKILL.md`: the MCP server for agents and the skill that teaches reading it.
- `CLAUDE.md` (`AGENTS.md` points to it): rules and layout for coding agents working on this repo.
- `docs/history/`: the original design summaries from the trading project (they mention the old layout and a Reader that is no longer part of this project).

## Principles
Mechanism here, politics yours: which sources run, how often, which domains may be fetched and which symbols are
watched are your choices, stored in `news.db`; nothing is enabled by default. Outside text (titles, bodies) is data:
stored verbatim (control characters removed, length capped), returned only in named fields, never interpreted.
