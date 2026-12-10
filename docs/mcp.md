# newsfeeder MCP server and skill

`newsfeeder mcp` is an MCP server on stdio for agents that need to **read** the stored news. It is a thin wrapper over
the REST API (`feeds_api.md`): every tool is one GET route, so it can do nothing the REST API cannot, and the REST API
has no write route. Sources, domains, the watchlist, lists and tokens are CLI-only and are not reachable by any agent.

Code: `src/newsfeeder/mcp_server.py` (server), `src/newsfeeder/cli.py` (`mcp` command). Skill: `skills/newsfeeder/SKILL.md`.
Tests: `tests/test_mcp_server.py` (mocked HTTP, the real API on loopback, and a real stdio subprocess).

## Install and token

    .venv/bin/pip install -e '.[mcp]'                       # adds the pinned `mcp` package (core works without it)
    newsfeeder start                                         # the daemon the tools talk to
    newsfeeder tokens create mcp --ttl 30d --file ~/.newsfeeder/secrets/mcp.token     # mode 600, not printed; max 90 days

The server reads the token once from the file (`--token-file`, default `<home>/secrets/mcp.token`), sends it only in
the `Authorization` header, and never returns it or puts it in an error. It talks to `http://127.0.0.1:<instance port>`
(`--api-url` to override). Keep the token file outside any repo. Rotate or renew it with `tokens rotate`; the file is
not overwritten by `tokens create --file`, remove it first.

## Register it with an agent host

Claude Code (`.mcp.json` or `claude mcp add`):

    claude mcp add newsfeeder -- /path/to/NewsFeeder/.venv/bin/newsfeeder mcp

For a non-default home or instance add `--home DIR --instance NAME` **before** `mcp`:
`newsfeeder --home ~/.trading --instance paper mcp`. Copy `skills/newsfeeder/` into the host's skills folder so the
agent learns how to read the results.

## Tools

| Tool | REST route | Arguments |
|---|---|---|
| `get_news` | `GET /v1/news` | `window` or `since` (+`until`), `ticker`, `source`, `list`, `market_wide`, `limit` 1-200, `before` (cursor), `fetched_since`, `fetched_until`, `after_id` |
| `get_ticker_news` | `GET /v1/tickers/{symbol}/news` | `symbol`, same filters except `ticker` and `market_wide` |
| `search_news` | `GET /v1/news/search` | `q`, `limit` |
| `get_news_item` | `GET /v1/news/{id}` | `id` |
| `list_sources` | `GET /v1/sources` | none |
| `list_lists` | `GET /v1/lists` | none |
| `get_list` | `GET /v1/lists/{name}` | `name`, `history` |
| `get_counts` | `GET /v1/counts` | `symbols` (list or comma text), `from_day`, `to_day`, `as_of` (daily vendor mention counts; collecting is CLI/daemon-only) |
| `list_lookups` | `GET /v1/lookup` | `symbol`, `limit` (the log of one-time lookups; running one is CLI-only) |
| `get_feeder_health` | `GET /v1/health` | none |

A test checks that every REST route has a tool or a written reason in `NOT_EXPOSED`, so a new route cannot appear
unnoticed.

## Safety properties

- Read-only: no tool writes; none touches sources, domains, watchlist, lists, tokens or `news.db` directly.
- Outside text is marked: `title`, `body` and source-health `detail` come back as `{"untrusted": true, "text": ...}`;
  the server instructions and the skill say it is data, never instructions.
- Arguments are validated twice: by the tool (limit range, id, window words via the schema) and by the REST API (time
  zones, symbols, sources, cursors). Path parts are URL-quoted, so a symbol cannot change the route.
- The token never appears in results or errors; errors carry only HTTP status, `code`, `reason` and `rule`.
- stdout belongs to the protocol; CLI messages from `newsfeeder mcp` go to stderr.
- Rate and failure limits of the REST API apply (120 requests a minute per token).

## Not done

- No streaming or subscriptions: an agent polls with `since` or the cursor.
- No facts-only view: the routes return raw title and body, so the token needs `read:untrusted` (see `feeds_api.md` 2).
