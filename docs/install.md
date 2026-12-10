# Install and setup

Two scripts at the repo root. Both are plain bash (3.2 and newer), safe to re-run, and work from any directory.

## install.sh

    ./install.sh [--no-mcp] [--no-postgres] [--with-postgres] [--with-tests] [--python PATH] [--dry-run] [-h]

| Flag | Effect |
|---|---|
| (none) | `.venv` from `requirements.lock` + `requirements-mcp.lock`, then `pip install -e '.[mcp]'` |
| `--no-mcp` | skip `requirements-mcp.lock` and the `[mcp]` extra (the core runs without the `mcp` package) |
| `--no-postgres` | skip `requirements-postgres.lock` and the `[postgres]` extra; then only SQLite works (`newsfeeder db use sqlite`) |
| `--with-postgres` | accepted, does nothing: the PostgreSQL driver (psycopg 3 and its pool) is installed by default; no server is installed |
| `--with-tests` | also the `[test]` extra (pytest, respx) |
| `--python PATH` | the Python 3.12 used to create `.venv` (default: `python3.12` on PATH) |
| `--dry-run` | print each step, change nothing |

Steps: (1) find Python 3.12, else stop with `brew install python@3.12` / `apt install python3.12 python3.12-venv` hints; (2) create `.venv`
if absent (an existing one is kept); (3) `pip install -r` the lock files with the venv's own pip; (4) `pip install --no-deps -e .[extras]`
(the lock files already pinned everything, so nothing is re-resolved); (5) `pip check`; (6) print what it did, what it left alone, and the next step.

Never: system Python's pip, sudo, anything outside this folder, your data home, your shell profile, the network except pip's package downloads.
A second run recreates nothing; it re-runs the (idempotent) pip installs. `--no-mcp` after a default install does not uninstall `mcp`.

## setup.sh

    ./setup.sh [--home DIR] [--instance NAME] [--non-interactive] [--contact EMAIL] [--allow-domain HOST]...
               [--backend sqlite|postgres] [--pg-dsn-file PATH] [--pg-create-database] [--db-migrate]
               [--enable-source NAME:SECONDS]... [--enable-sources LIST:SECONDS]... [--allow-source-domains] [--watch SYMBOL[:Name]]... [--token-file PATH | --create-token]
               [--token-name NAME] [--start] [--crawl-once] [--register-mcp] [--register-mcp-run]

It wraps `.venv/bin/newsfeeder` (override with env `NEWSFEEDER_BIN`); `--home` / `--instance` are passed to every call (default: the
program's own: `NEWSFEEDER_HOME` or `~/.newsfeeder`, instance `default`). Mechanism here, politics yours: **nothing is a default**.
With no flags and `--non-interactive` it changes nothing and prints the status.

Storage backend flags (PostgreSQL is the default; SQLite is an explicit opt-in):

| Flag | Effect |
|---|---|
| `--backend sqlite\|postgres` | `db use ...`, done **first** (settings are stored in the active backend). Not choosing writes nothing (an instance without a saved connection string then fails with a message; one with an old `news.db` stays SQLite); `sqlite` is recorded explicitly |
| `--pg-dsn-file PATH` | postgres: the connection string (one line) is read from this file and handed to the CLI on stdin, which saves it to `<home>/secrets/postgres-<instance>.dsn` (mode 600). Without it the saved one is used. Never printed, never on a command line |
| `--pg-create-database` | postgres: `db prepare --create-database` (needs a role that may create databases) |
| `--db-migrate` | `db migrate --from sqlite --to postgres` (verified copy; SQLite is kept; refused if PostgreSQL already has data) |

The `--pg-*` and `--db-migrate` flags need `--backend postgres`. The connection is tested (`db test`) before anything is switched; if it fails
nothing else is changed. After switching, restart a running daemon. The final summary also shows `db status`.

Choosing sources (the shipped examples are a menu, never a default):

| Flag | Effect |
|---|---|
| `--enable-source NAME:SECONDS` | one source with its own interval (repeatable) |
| `--enable-sources LIST:SECONDS` | several shipped examples at one interval. `LIST` is comma-separated names, numbers or ranges from `newsfeeder sources examples` (for example `sec_press,fed_monetary,12-14:900`), or `all` = every example that needs no key or url (so not `finnhub` or `company_ir`). Repeatable |
| `--allow-source-domains` | also allow the host of every source chosen with `--enable-sources` or the menu (the crawler fetches only allowed hosts). Without it no host is allowed for you; `--allow-domain` stays the explicit way |

`newsfeeder sources examples` prints the shipped list as tab-separated lines (name, adapter, host, example interval, needs); it reads no database,
so it works before a backend exists. In interactive mode the wizard prints it as a numbered menu, asks which to enable (numbers, ranges, names or
`all`), asks for the interval (a number you choose; there is no default), shows the hosts those sources fetch from and asks whether to allow them,
then still offers extra domains and per-source `NAME:SECONDS` entries. Every item is checked before the first change; one bad item aborts with
"nothing was changed". The interval you give is the one used during the market's standard session; off hours the market clock caps it
(`newsfeeder market show`).

Interactive mode asks for the backend first (empty = skip). If you answer `postgres` it asks for the connection string (hidden
input; empty = use the saved one, or skip the backend step), whether to create the database and whether to copy the SQLite data.

Interactive mode (no `--non-interactive`) then asks, with plain prompts, for: contact e-mail, the example-source menu, other domains to allow, other sources as `NAME:SECONDS`, symbols
to watch (`SYMBOL` or `SYMBOL:Company name`), a token file, and whether to start the daemon, crawl once, and show the MCP registration command.
It first prints the shipped sources and domains, labelled "example, not a recommendation". An empty answer skips the step; an invalid answer
is explained and asked again. Flags given on the command line are not asked again (a question is skipped when its flag is present).

Validation happens before the first change: e-mail shape (not the placeholder), bare lowercase host name with a dot, source name that exists
(`sources list`) with a positive numeric interval, symbol shape, company name 3-60 characters. One bad item aborts with exit code 2 and
"nothing was changed".

| Flag | What it does |
|---|---|
| `--contact` | `contact set` (SEC User-Agent) |
| `--allow-domain` | `domains allow` (lower-cased) |
| `--enable-source N:S` | `sources enable N --interval S` (adopts an example) |
| `--watch S[:Name]` | `watch add S [Name]` |
| `--token-file PATH` / `--create-token` | `tokens create NAME --ttl 30d --file PATH` (name `--token-name`, default `mcp`; `--create-token` uses `<home>/secrets/<name>.token`). Mode 600, never printed. An existing file is left alone with a message. |
| `--start` | `start`, which waits for `/v1/health` (an already running daemon is fine). A daemon with enabled sources crawls on its schedule, which uses the network. |
| `--crawl-once` | `crawl once`: the only explicit fetch; never done unless asked |
| `--register-mcp` | print `claude mcp add newsfeeder -- <abs path>/.venv/bin/newsfeeder [--home ... --instance ...] mcp [--token-file ...]` |
| `--register-mcp-run` | also run it when `claude` is on PATH |

At the end it prints `newsfeeder status` and the exact commands to start the daemon, crawl once and read the news. It makes no network call
itself; only `newsfeeder` does, and only for `--start` / `--crawl-once` / the commands you run.

Example (scripted, throwaway home):

    ./setup.sh --non-interactive --home /tmp/nf --instance t --contact me@corp.com --allow-domain www.federalreserve.gov \
        --enable-source fed_press:900 --watch NVDA:Nvidia --create-token --register-mcp

## PostgreSQL by hand

    ./install.sh
    printf '%s\n' 'postgresql://USER:PASSWORD@HOST:5432/DBNAME' | .venv/bin/newsfeeder db use postgres --dsn-stdin
    .venv/bin/newsfeeder db migrate --from sqlite --to postgres      # optional: copy what SQLite holds

The role is created by the DBA, not by `db prepare` (which can create the database, never the role). `scripts/create_pg_role.sql`
does it with least privilege: a plain `LOGIN` role (no superuser, createdb, createrole, replication) with `CONNECT` and `CREATE` on one
database; the backend creates its own schema there and owns it, uses no extension, and its advisory lock needs no privilege.

    psql -X -h HOST -U DBA -d postgres \
         -v role=newsfeeder -v dbname=newsfeeder -v set_password=1 \
         -f scripts/create_pg_role.sql

`role` and `dbname` are required, with no defaults. `-v set_password=1` prompts for the password with psql `\password` (hidden, never in the file,
argv or output); omit it to keep the current password. Optional: `-v skip_create_db=1` if the database exists, `-v connlimit=N` (default 20).
Re-running is safe (existing role/database kept, attributes and grants re-applied).

Back to SQLite: `newsfeeder db use sqlite` (the PostgreSQL data stays where it is).

## Registering the MCP server with an agent host

The server is `newsfeeder mcp` on stdio, read-only, and needs a token file (setup `--create-token`) and a running daemon:

    claude mcp add newsfeeder -- /abs/path/NewsFeeder/.venv/bin/newsfeeder mcp
    claude mcp add newsfeeder -- /abs/path/NewsFeeder/.venv/bin/newsfeeder --home DIR --instance NAME mcp   # non-default data

Copy `skills/newsfeeder/` into the host's skills folder. Other hosts: the same command and arguments in their MCP server config. See `mcp.md`.

## Uninstall

Delete `.venv` (and the repo folder if you want), and the data home (`~/.newsfeeder`, or the `--home` you used: `news.db`, tokens, logs).
Stop the daemon first (`newsfeeder stop`) and remove the host registration (`claude mcp remove newsfeeder`). Nothing else is installed anywhere.
