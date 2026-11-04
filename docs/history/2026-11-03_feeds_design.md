# 2026-11-03 - feeds daemon design note

Decisions (user): `feeds` is a REST daemon that crawls financial news into its own DB with dates/times, source, link to the original and related tickers, and serves the latest news by time window (minute, hour, day, week, month, year, or since an absolute time) and ticker; the consumer is a skill. A small model (the Reader) may extract tickers/facts into the DB: agreed as a pipeline stage with no tools, no network, no token, closed schema, validated in code. Database: SQLite (own `news.db`, WAL, FTS5). **`news.db` is included in the encrypted Drive snapshot** (permanent archive).

Written: `design_docs/feeds.md` (schema `items`/`item_tickers`/`facts`/`items_fts`, crawl rules, rule-based tagging, REST v1 routes, scopes, Reader, safety tests, build order); pointer added in `components.md` 12.11. No code.

Build order: (1) store + crawler + rule-based tags + REST + CLI, no model; (2) `sync` includes `news.db`; (3) IBKR intraday bars; (4) Reader and `facts`; (5) `mcp` tools + skill.

Open for the user: which news sources to enable (none by default; example list labelled), retention (default keep all), Reader model, first consumer under `research` (`read:untrusted`). Not verified: any crawl source, SEC/RSS terms of use, `news.db` size growth, the sync change.
