"""`newsfeeder ...`: the news sources, one crawl, the stored news, tokens and the daemon (docs/feeds.md).

  newsfeeder [--home DIR] [--instance NAME] [--port N] COMMAND
    run                                              the daemon in the foreground (default when no command is given)
    start | stop                                     the daemon in the background (pidfile, log file)
    sources list|examples|enable NAME --interval SECONDS|disable NAME
    domains list|allow HOST|deny HOST                (the crawler's domain allow-list)
    watch list|add SYMBOL [NAME ...]|rm SYMBOL      (the symbols the ticker tagger looks for)
    lists list|show NAME [--history]|create NAME [--description T]|rm NAME|rename OLD NEW|add NAME SYMBOL...|
          remove NAME SYMBOL...|adopt-watch NAME|export NAME|import NAME [FILE|-]   (named ticker lists)
    names list|set SYMBOL NAME [NAME ...]|rm SYMBOL  (company names the tagger matches)
    contact show|set EMAIL                           (sent to SEC in the User-Agent)
    crawl once                                       (every enabled source now; the daemon does this on a schedule)
    lookup SYMBOL [--limit N]|list|purge SYMBOL... [--dry-run|--yes]   (ONE explicit EODHD news retrieval of one ticker; no subscription)
    counts backfill --days N [SYMBOL...]|collect|show SYMBOL... [--from D --to D --as-of ISO]|schedule set --at HH:MM --tz ZONE --weekdays mon-fri|show|clear   (daily EODHD news counts of the list `news_intensity`; no default schedule)
    news [SYMBOL] [--window W | --since ISO] [--until ISO] [--fetched-since ISO] [--fetched-until ISO] [--after-id N] [--source S] [--list NAME] [--market-wide] [--limit N]
    sink set --url URL --token-file PATH|off [--discard]|status|test   (event sink, default off)
    market show|set [--tz --open --close --lead-minutes --offhours-interval]|holidays list|examples|add DATE --kind closed|early [--close HH:MM] [--name T]|rm DATE|reset   (market clock)
    status
    db status|use sqlite|postgres|test|prepare|migrate   (storage backend: SQLite default, optional PostgreSQL)
    tokens create NAME --ttl 30d|list|revoke NAME|rotate NAME [--grace 1h] [--file PATH]|audit [--failed] [--user NAME --json]

Mechanism vs politics: which sources run, how often, which domains may be fetched, which symbols are watched and the
company names used for matching are the user's choices, stored in `news.db` (settings). Nothing is enabled by default;
the shipped list (`sources.EXAMPLE_SOURCES`) is shown labelled "example, not a recommendation" and a source becomes
active only when the user enables it, with an interval the user gives (there is no default interval). All output
goes through `out`.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from newsfeeder import config, counts as counts_mod, daemon, eodhd_schedule, lookup as lookup_mod, market as market_clock, sink as event_sink, dbcmd, dbconfig, lists, settings, sources as news_sources
from newsfeeder.auth import AuthStore, _parse_token, _sha, parse_ttl
from newsfeeder.clock import SystemClock
from newsfeeder.errors import ConfigError, FeedError, NewsFeederError, check_interval
from newsfeeder.fetch import PLACEHOLDER_CONTACT, check_symbol, resolve_contact, valid_contact
from newsfeeder.store import WINDOWS
from newsfeeder.tagging import MIN_NAME_LEN

ACTOR = "user:cli"
SOURCES_KEY, DOMAINS_KEY, NAMES_KEY = settings.SOURCES_KEY, settings.DOMAINS_KEY, settings.NAMES_KEY
MAX_NAMES, MAX_NAME_LEN = 10, 60          # input hygiene only: how many names and how long, not which names
EXAMPLE_LABEL = "example, not a recommendation"
START_WAIT_S, STOP_WAIT_S = 15, 35


def run(args, instance, *, out=print, clock=None, fetcher=None):
    clock = clock or SystemClock()
    cmd = args.cmd
    try:
        if cmd == "start":
            return _start(instance, out)
        if cmd == "stop":
            return _stop(instance, out)
        if cmd == "tokens":
            return _tokens(args, instance, clock, out)
        if cmd == "mcp":
            return _mcp(args, instance)
        if cmd == "db":
            return dbcmd.run(args, instance, clock, out)
        if cmd == "lookup" and args.symbol not in ("list", "purge") and args.dry_run:
            out("error: newsfeeder lookup SYMBOL fetches and writes; --dry-run only applies to 'newsfeeder lookup purge'")
            return 2
        if cmd == "sources" and args.sources_cmd == "examples":      # a shipped list: needs no database
            return _sources(args, None, out)
        store = dbconfig.open_store(instance, clock, writer=cmd == "crawl")
        try:
            if cmd == "sources":
                return _sources(args, store, out)
            if cmd == "domains":
                return _domains(args, store, out)
            if cmd == "names":
                return _names(args, store, out)
            if cmd == "watch":
                return _watch(args, store, out)
            if cmd == "lists":
                return _lists(args, store, out)
            if cmd == "contact":
                return _contact(args, store, out)
            if cmd == "market":
                return _market(args, store, clock, out)
            if cmd == "sink":
                return _sink(args, store, out)
            if cmd == "crawl":
                return _crawl(store, clock, fetcher, out)
            if cmd == "lookup":
                return _lookup(args, instance, store, fetcher, out)
            if cmd == "counts":
                return _counts(args, instance, store, clock, fetcher, out)
            if cmd == "eodhd-refresh":
                return _eodhd_refresh(args, instance, store, clock, fetcher, out)
            if cmd == "news":
                return _news(args, store, out)
            return _status(instance, store, clock, out)
        finally:
            store.close()
    except (NewsFeederError, ValueError) as e:
        out(f"error: {e}")
        return 1
    except Exception as e:
        if type(e).__module__.split(".")[0] not in ("psycopg", "psycopg_pool"):
            raise
        out(f"error: PostgreSQL: {dbconfig.scrub(str(e).strip(), _dsn_or_none(instance))}")
        return 1


def _dsn_or_none(instance):
    try:
        return dbconfig.resolve(instance).dsn
    except NewsFeederError:
        return None


# ---- sources and domains (user politics, stored in news.db) ---------------------------------------------------
def _sources(args, store, out):
    cmd = args.sources_cmd
    if cmd == "examples":
        out(f"# {EXAMPLE_LABEL}; none is enabled until you choose it. name, adapter, host, example interval (s), needs")
        for e in news_sources.EXAMPLE_SOURCES:
            out("\t".join([e["name"], e["adapter"], news_sources.example_host(e) or "-", str(int(e["interval_s"])),
                           news_sources.example_needs(e) or "-"]))
        return 0
    sources = settings.stored_sources(store)
    by_name = {s["name"]: s for s in sources}
    if cmd == "list":
        out(f"{'source':16} {'adapter':12} {'state':9} {'interval':>8}")
        for s in sources:
            out(f"{s['name']:16} {s['adapter']:12} {'enabled' if s.get('enabled') else 'disabled':9} {int(s.get('interval_s', 0)):>7}s")
        shown = [e for e in news_sources.EXAMPLE_SOURCES if e["name"] not in by_name]
        if shown:
            out(f"not adopted yet ({EXAMPLE_LABEL}; adopt with: sources enable NAME --interval SECONDS):")
            for e in shown:
                out(f"  {e['name']:16} {e['adapter']:12} example interval {int(e['interval_s'])}s")
        return 0
    name = args.name
    if cmd == "enable":
        if name not in by_name:
            example = next((e for e in news_sources.EXAMPLE_SOURCES if e["name"] == name), None)
            if example is None:
                out(f"error: no source {name!r}; known: {', '.join(sorted(e['name'] for e in news_sources.EXAMPLE_SOURCES))}")
                return 2
            by_name[name] = dict(example, params=dict(example.get("params") or {}))
            sources.append(by_name[name])
        if args.interval is None:
            out("error: give --interval SECONDS: how often to fetch is your choice, there is no default")
            return 2
        try:
            args.interval = check_interval(args.interval, "--interval")
        except ConfigError as e:
            out(f"error: {e}")
            return 2
        by_name[name].update(enabled=True, interval_s=args.interval)
    else:
        if name not in by_name:
            out(f"error: no stored source {name!r}")
            return 2
        by_name[name]["enabled"] = False
    changed = store.set_setting(SOURCES_KEY, sources, actor=ACTOR, reason=f"sources {cmd} {name}")
    out(f"{name}: {'enabled, every ' + str(args.interval) + 's' if cmd == 'enable' else 'disabled'}"
        + ("" if changed else " (no change)"))
    if cmd == "enable":
        out("the crawler fetches only allowed domains: see 'domains list'")
    return 0


def _domains(args, store, out):
    current = settings.stored_domains(store)
    if args.domains_cmd == "list":
        out(f"allowed ({len(current)}): {' '.join(current) or '-'}")
        out(f"example list ({EXAMPLE_LABEL}): {' '.join(news_sources.EXAMPLE_ALLOWED_DOMAINS)}")
        return 0
    host = args.host.strip().lower()
    if not host or "/" in host or " " in host or ":" in host:
        out("error: give a bare host name, such as www.sec.gov")
        return 2
    new = sorted(set(current) | {host}) if args.domains_cmd == "allow" else sorted(set(current) - {host})
    changed = store.set_setting(DOMAINS_KEY, new, actor=ACTOR, reason=f"domains {args.domains_cmd} {host}")
    out(f"{host}: {'allowed' if args.domains_cmd == 'allow' else 'removed'}" + ("" if changed else " (no change)"))
    return 0


def _symbol(text, out):
    try:
        return check_symbol(text)
    except FeedError as e:
        out(f"error: {e}")
        return None


def _watch(args, store, out):
    """The symbols the tagger looks for. Nothing is shipped or guessed."""
    watched = settings.stored_watch(store)
    if args.watch_cmd == "list":
        names = settings.stored_names(store)
        for sym in watched:
            out(f"{sym:8} {', '.join(names.get(sym, [])) or '- (no names: only the symbol is matched)'}")
        if not watched:
            out("no watched symbols; add some with: watch add SYMBOL [NAME ...]")
        return 0
    sym = _symbol(args.symbol, out)
    if sym is None:
        return 2
    if args.watch_cmd == "rm":
        if sym not in watched:
            out(f"{sym}: not watched")
            return 2
        store.set_setting(settings.WATCH_KEY, [s for s in watched if s != sym], actor=ACTOR, reason=f"watch rm {sym}")
        out(f"{sym}: removed")
        return 0
    if args.names:
        code = _set_names(store, sym, args.names, out)
        if code:
            return code
    changed = store.set_setting(settings.WATCH_KEY, sorted(set(watched) | {sym}), actor=ACTOR, reason=f"watch add {sym}")
    out(f"{sym}: watched" + ("" if changed else " (no change)"))
    return 0


def _set_names(store, sym, raw_names, out):
    stored = settings.stored_names(store)
    names = []
    for n in raw_names:
        n = " ".join(n.split())
        if len(n) < MIN_NAME_LEN or len(n) > MAX_NAME_LEN:
            out(f"error: a name must be {MIN_NAME_LEN}-{MAX_NAME_LEN} characters, got {n!r}")
            return 2
        if n.lower() not in {x.lower() for x in names}:
            names.append(n)
    if len(names) > MAX_NAMES:
        out(f"error: at most {MAX_NAMES} names per symbol")
        return 2
    stored[sym] = names
    changed = store.set_setting(NAMES_KEY, stored, actor=ACTOR, reason=f"names set {sym}")
    out(f"{sym}: names " + ", ".join(names) + ("" if changed else " (no change)"))
    return 0


def _names(args, store, out):
    """Company names per symbol for the ticker tagger. Stored as given by the user; nothing is shipped or guessed."""
    stored = settings.stored_names(store)
    if args.names_cmd == "list":
        shown = settings.watchlist_names(store)
        for sym, names in shown.items():
            out(f"{sym:8} {', '.join(names) if names else '- (no names: only the symbol is matched)'}")
        for sym in sorted(set(stored) - set(shown)):
            out(f"{sym:8} {', '.join(stored[sym])}   (not watched: ignored)")
        if not shown and not stored:
            out("no watched symbols and no names; add symbols with: watch add SYMBOL")
        return 0
    sym = _symbol(args.symbol, out)
    if sym is None:
        return 2
    if args.names_cmd == "rm":
        if sym not in stored:
            out(f"{sym}: no names stored")
            return 2
        del stored[sym]
        changed = store.set_setting(NAMES_KEY, stored, actor=ACTOR, reason=f"names rm {sym}")
        out(f"{sym}: names removed" + ("" if changed else " (no change)"))
        return 0
    code = _set_names(store, sym, args.names, out)
    if code:
        return code
    watched = settings.stored_watch(store)
    if sym not in watched:                           # naming a symbol means watching it
        store.set_setting(settings.WATCH_KEY, sorted(set(watched) | {sym}), actor=ACTOR, reason=f"names set {sym}")
    return 0


def _lists(args, store, out):
    """Named ticker lists. A symbol may be in many lists; the watched set is the union, each symbol once."""
    cmd = args.lists_cmd
    kw = {"actor": ACTOR}
    try:
        if cmd == "list":
            rows = lists.list_lists(store)
            for r in rows:
                n = len(lists.members(store, r["name"]))
                out(f"{r['name']:16} {n:>4} symbols  {r['description']}")
            if not rows:
                out("no lists; create one with: lists create NAME")
            return 0
        name = args.name.strip().lower()
        if cmd == "show":
            row = lists.get_list(store, name)
            if row is None:
                out(f"error: no list {name!r}")
                return 2
            out(f"{name}" + (" (legacy flat watchlist, read-only here)" if row["legacy"] else "")
                + (f": {row['description']}" if row["description"] else ""))
            for m in lists.members(store, name, history=args.history):
                gone = f", removed {m['removed_at']}" if m["removed_at"] else ""
                others = [x for x in lists.lists_of(store, m["symbol"]) if x != name]
                out(f"  {m['symbol']:10} since {m['added_at'] or '-'}{gone}"
                    + (f"   (also in: {', '.join(others)})" if others and not m["removed_at"] else ""))
            return 0
        if cmd == "export":
            if lists.get_list(store, name) is None:
                out(f"error: no list {name!r}")
                return 2
            for sym in lists.list_symbols(store, name):
                out(sym)
            return 0
        if cmd == "import":
            text = sys.stdin.read() if args.file in (None, "-") else Path(args.file).expanduser().read_text()
            syms = lists.parse_symbols(text)              # all-or-nothing: validated before the first change
            if not syms:
                out("error: no symbols to import")
                return 2
            if name == lists.LEGACY:
                raise lists.ListsError("'default' is the legacy watchlist: import into a real list")
            if lists.get_list(store, name) is None:
                lists.create_list(store, name, "", reason=f"lists import {name}", **kw)
            new = lists.add_members(store, name, syms, reason=f"lists import {name}", **kw)
            out(f"{name}: imported {len(new)} new of {len(syms)} symbols")
            return 0
        if cmd == "create":
            lists.create_list(store, name, args.description or "", reason=f"lists create {name}", **kw)
            out(f"list {name}: created")
        elif cmd == "rm":
            lists.remove_list(store, name, reason=f"lists rm {name}", **kw)
            out(f"list {name}: removed (history and stored news are kept)")
        elif cmd == "rename":
            lists.rename_list(store, name, args.new, reason=f"lists rename {name} {args.new}", **kw)
            out(f"list {name}: renamed to {args.new.strip().lower()}")
        elif cmd == "add":
            new = lists.add_members(store, name, args.symbols, reason=f"lists add {name}", **kw)
            out(f"{name}: " + (f"added {', '.join(new)}" if new else "no change"))
        elif cmd == "remove":
            done = lists.remove_members(store, name, args.symbols, reason=f"lists remove {name}", **kw)
            out(f"{name}: removed {', '.join(done)} (history kept; stored news kept)")
        else:  # adopt-watch
            moved = lists.adopt_watch(store, name, reason=f"lists adopt-watch {name}", **kw)
            out(f"moved {len(moved)} symbols from the legacy watchlist into list {name}" if moved
                else "the legacy watchlist is empty: nothing to move")
    except NewsFeederError as e:
        out(f"error: {e}")
        return 2
    return 0


def _contact(args, store, out):
    stored = store.get_setting(settings.CONTACT_KEY, "")
    if args.contact_cmd == "show":
        contact, source = resolve_contact(stored)
        out(f"contact: {contact} ({source})")
        return 0
    value = args.email.strip()
    if not valid_contact(value):
        out(f"error: give your own e-mail address (not {PLACEHOLDER_CONTACT})")
        return 2
    changed = store.set_setting(settings.CONTACT_KEY, value, actor=ACTOR, reason="contact set")
    out(f"contact: {value}" + ("" if changed else " (no change)"))
    return 0


# ---- market clock (user state in news.db; defaults are labelled examples; same commands as the DataFeeder) --------
def _market(args, store, clock, out):
    cmd = args.market_cmd
    kw = {"actor": ACTOR}
    if cmd == "show":
        _market_show(store, clock, out)
        return 0
    if cmd == "set":
        changes = {"tz": args.tz, "open": args.open, "close": args.close, "lead_minutes": args.lead_minutes,
                   "offhours_interval_s": args.offhours_interval}
        if all(v is None for v in changes.values()):
            out("error: nothing to change; give --tz, --open, --close, --lead-minutes or --offhours-interval")
            return 2
        market_clock.set_clock(store, changes, reason="market set " + " ".join(k for k, v in changes.items() if v is not None), **kw)
        _market_show(store, clock, out)
        return 0
    hcmd = args.holidays_cmd
    if hcmd in ("list", "examples"):
        items = market_clock.stored_holidays(store) if hcmd == "list" else list(market_clock.EXAMPLE_HOLIDAYS)
        label = "stored list" if hcmd == "list" and market_clock.holidays_stored(store) else f"{EXAMPLE_LABEL}; check against the exchange"
        out(f"holidays and early closes ({label}):" if hcmd == "list" else f"shipped holidays ({EXAMPLE_LABEL}); the first add/rm copies them into your list")
        for h in items:
            out(f"  {h.day}  " + ("closed" if h.kind == "closed" else f"early close {h.close}") + (f"  {h.name}" if h.name else ""))
        return 0
    if hcmd == "add":
        h = market_clock.add_holiday(store, args.date, args.kind, args.close, args.name or "", reason=f"market holidays add {args.date}", **kw)
        out(f"{h.day}: " + ("closed" if h.kind == "closed" else f"early close at {h.close}"))
    elif hcmd == "rm":
        market_clock.remove_holiday(store, args.date, reason=f"market holidays rm {args.date}", **kw)
        out(f"{args.date}: removed")
    else:
        market_clock.reset_holidays(store, reason="market holidays reset", **kw)
        out(f"stored holiday list dropped; the shipped examples apply again ({EXAMPLE_LABEL})")
    return 0


def _market_show(store, clock, out):
    m, src = market_clock.load(store), market_clock.sources(store)
    mark = lambda k: "" if src[market_clock.__dict__[k]] == "stored" else f"  ({EXAMPLE_LABEL})"
    ph, change = market_clock.phase(clock.now(), m)
    z = market_clock.ZoneInfo(m.tz)
    out(f"market zone {m.tz}{mark('TZ_KEY')}: session {m.open}-{m.close}{mark('OPEN_KEY') or mark('CLOSE_KEY')}")
    out(f"  standard speed from {m.lead_minutes} min before the open{mark('LEAD_KEY')}")
    out(f"  off hours: sources run at most every {int(m.offhours_interval_s)}s{mark('OFFHOURS_KEY')} (news is never paused)")
    out(f"now: {ph}; next change to {'offhours' if ph == market_clock.STANDARD else 'standard'} at "
        f"{change.astimezone(z):%Y-%m-%d %H:%M %Z}  (local {clock.now().astimezone(z):%Y-%m-%d %H:%M %Z})")


# ---- crawl, news, status --------------------------------------------------------------------------------------
def _crawl(store, clock, fetcher, out):
    from newsfeeder.crawler import Crawler            # lazy: the crawler pulls in the HTTP client
    sources = settings.stored_sources(store)
    if not [s for s in sources if s.get("enabled")]:
        out("no source is enabled; see: newsfeeder sources list")
        return 2
    if fetcher is None:
        fetcher = news_sources.build_fetcher(settings.stored_domains(store),
                                           resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0])
    reports = Crawler(store, fetcher, clock, sources, lambda: settings.watchlist_names(store)).crawl_once()
    failed = 0
    for name, rep in reports.items():
        failed += not rep.ok
        out(f"{name:16} {rep.new} new, {rep.duplicate} duplicate, {rep.not_modified} not modified"
            + (f", {len(rep.errors)} error(s): {rep.errors[0][:120]}" if rep.errors else ""))
    return 1 if failed == len(reports) else 0         # one failing source never fails the run; all failing does


def _lookup(args, instance, store, fetcher, out):
    """`lookup SYMBOL`: one retrieval, stored. `lookup list`, `lookup purge SYMBOL...` (dry run unless --yes)."""
    if args.symbol not in ("list", "purge") and getattr(args, "dry_run", False):
        out("error: newsfeeder lookup SYMBOL fetches and writes; --dry-run only applies to 'newsfeeder lookup purge'")
        return 2
    if args.symbol == "list":
        rows = store.lookups()
        if not rows:
            out("no lookups yet")
        for r in rows:
            out(f"{r['looked_up_at'][:19]}Z {r['symbol']:8} {r['provider']}  fetched {r['items_fetched']}, new {r['items_new']}, "
                f"requests {r['requests']}")
        return 0
    if args.symbol == "purge":
        return _lookup_purge(args, store, out)
    if args.symbols:
        out("error: lookup takes one symbol (for `purge`, use: newsfeeder lookup purge SYMBOL...)")
        return 2
    limit = lookup_mod.DEFAULT_LIMIT if args.limit is None else args.limit
    symbol, _ = lookup_mod.eodhd_code(args.symbol)                    # all input checked before the token is read or anything is sent
    lookup_mod.check_limit(limit)
    if fetcher is None:
        fetcher = news_sources.build_fetcher(settings.stored_domains(store),
                                             resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0])
    try:
        fetcher.check_domain(news_sources.EodhdNewsAdapter.BASE)
    except FeedError:
        raise FeedError(f"domain not allowed: {news_sources.EODHD_HOST}; allow it first with: {lookup_mod.ALLOW_COMMAND}") from None
    r = lookup_mod.run_lookup(store, fetcher, symbol, limit=limit, token=lookup_mod.read_token(instance))
    if getattr(args, "as_json", False):
        import json
        out(json.dumps({"symbol": r.symbol, "fetched": r.fetched, "new": r.new, "duplicate": r.duplicate,
                        "rejected": r.rejected, "newest": r.newest, "oldest": r.oldest,
                        "requests": r.requests, "note": r.note}, sort_keys=True))
        return 0
    out(f"{r.symbol}: fetched {r.fetched}, new {r.new}, duplicate {r.duplicate}"
        + (f", refused {r.rejected} malformed" if r.rejected else ""))
    out(f"newest {r.newest or '-'}  oldest {r.oldest or '-'}  requests {r.requests} (about 5 EODHD API calls each)")
    out(f"note: {r.note}")
    return 0


def _counts(args, instance, store, clock, fetcher, out):
    """`counts backfill|collect|show|schedule`: daily vendor mention counts (counts.py). Reads and writes only `news_counts`."""
    cmd = args.counts_cmd
    if cmd == "schedule":
        return _counts_schedule(args, store, out)
    if cmd == "show":
        return _counts_show(args, store, out)
    if cmd == "backfill":
        days = args.days
        if isinstance(days, bool) or not 1 <= days <= counts_mod.MAX_BACKFILL_DAYS:
            raise FeedError(f"--days must be a whole number from 1 to {counts_mod.MAX_BACKFILL_DAYS}")
        if args.symbols:
            symbols, skipped = list(counts_mod.eodhd_codes(args.symbols)), []          # explicit symbols: any refusal stops before a request
        else:
            symbols, skipped = counts_mod.list_symbols(store)
            if not symbols:
                raise counts_mod.empty_list_error()
        retro = True
    else:                                                                            # collect
        days, retro = counts_mod.COLLECT_DAYS, False
        symbols, skipped = counts_mod.list_symbols(store)
        if not symbols:
            raise counts_mod.empty_list_error()
    if fetcher is None:
        fetcher = news_sources.build_fetcher(settings.stored_domains(store),
                                             resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0])
    try:
        fetcher.check_domain(counts_mod.BASE)
    except FeedError:
        raise FeedError(f"domain not allowed: {news_sources.EODHD_HOST}; allow it first with: {counts_mod.ALLOW_COMMAND}") from None
    r = counts_mod.run_counts(store, fetcher, symbols, days=days, retro=retro, token=lookup_mod.read_token(instance), clock=clock)
    out(f"{r.symbols} symbol(s), {r.window[0]} to {r.window[1]}: new {r.new}, unchanged {r.unchanged}, requests {r.requests}"
        + (" (backfill: rows are marked retro)" if retro else ""))
    if r.missing:
        out(f"not in the vendor's answer (kept missing, not stored as 0): {', '.join(r.missing)}")
    if skipped:
        out(f"skipped list members the vendor endpoint cannot serve: {', '.join(skipped)}")
    if r.outage_rows:
        out(f"{r.outage_rows} row(s) flagged suspect_outage (every ticker had 0 that day)")
    out(f"note: {counts_mod.NOTE}")
    return 0


def _eodhd_refresh(args, instance, store, clock, fetcher, out):
    sub = args.refresh_cmd
    if sub == "set":
        sched = eodhd_schedule.make_schedule(
            enabled=True,
            list_name=args.list_name,
            limit=args.limit,
            business_interval_s=args.business_interval,
            off_interval_s=args.off_interval,
        )
        eodhd_schedule.set_schedule(store, sched, actor=ACTOR)
        out(
            f"eodhd-refresh enabled: list={sched['list']} limit={sched['limit']} "
            f"business={sched['business_interval_s']}s offhours={sched['off_interval_s']}s"
        )
        return 0
    if sub == "disable":
        changed = eodhd_schedule.disable_schedule(store, actor=ACTOR)
        out("eodhd-refresh disabled" if changed else "eodhd-refresh already disabled or not configured")
        return 0
    if sub == "run":
        sched = eodhd_schedule.get_schedule(store) or eodhd_schedule.make_schedule()
        if fetcher is None:
            fetcher = news_sources.build_fetcher(settings.stored_domains(store), resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0])
        fetcher.check_domain(news_sources.EodhdNewsAdapter.BASE)
        token = lookup_mod.read_token(instance)
        rep = eodhd_schedule.refresh(store, fetcher, list_name=sched["list"], limit=sched["limit"], token=token, clock=clock)
        eodhd_schedule.mark_ran(store, clock.now())
        out(
            f"eodhd-refresh ({rep.list_name}): {rep.new} new, {rep.duplicate} duplicate, "
            f"{rep.requests} request(s), {rep.symbols} symbol(s), skipped={len(rep.skipped)}, errors={len(rep.errors)}"
        )
        return 0 if not rep.errors else 1
    sched = eodhd_schedule.get_schedule(store)
    if sched is None:
        out("eodhd-refresh: not configured (disabled)")
        return 0
    ms = market_clock.load(store)
    ph, iv = eodhd_schedule.interval_for(clock.now(), sched, ms)
    last = store.get_setting(eodhd_schedule.LAST_RUN_KEY) or "-"
    out(
        f"eodhd-refresh: {'enabled' if sched['enabled'] else 'disabled'}  list={sched['list']}  "
        f"limit={sched['limit']}  business={sched['business_interval_s']}s  offhours={sched['off_interval_s']}s"
    )
    out(f"market phase now: {ph} (active interval {iv}s); last run: {last}")
    return 0


def _counts_show(args, store, out):
    symbols = [check_symbol(s).replace(".", "-") for s in args.symbols]     # stored canonical: BRK.B -> BRK-B
    for what, value in (("--from", args.day_from), ("--to", args.day_to)):
        if value is not None and not counts_mod._valid_day(value):
            raise FeedError(f"{what} must be a date YYYY-MM-DD")
    as_of = None
    if args.as_of:
        try:
            as_of = datetime.fromisoformat(args.as_of.replace("Z", "+00:00"))
        except ValueError:
            raise FeedError("--as-of must be an ISO 8601 time with a zone, e.g. 2026-11-20T21:00:00Z") from None
        if as_of.tzinfo is None:
            raise FeedError("--as-of must carry a time zone (use Z or +00:00)")
    rows = store.counts_asof(symbols, args.day_from, args.day_to, as_of)
    if not rows:
        out("no counts stored for that selection")
    for r in rows:
        norm = "-" if r["vendor_norm"] is None else f"{r['vendor_norm']:.4f}"
        flags = (" retro" if r["retro"] else "") + (" suspect_outage" if r["suspect_outage"] else "")
        out(f"{r['symbol']:8} {r['day']}  count {r['count']:>4}  vendor_norm {norm}  known {r['ingest_time'][:19]}Z{flags}")
    out(f"note: {counts_mod.NOTE}")
    return 0


def _counts_schedule(args, store, out):
    sub = args.schedule_cmd
    if sub == "set":
        sched = counts_mod.make_schedule(args.at, args.tz, args.weekdays)
        counts_mod.set_schedule(store, sched, actor=ACTOR)
    elif sub == "clear":
        counts_mod.clear_schedule(store, actor=ACTOR)
        out("schedule cleared; the daily counts job no longer runs")
        return 0
    sched = counts_mod.get_schedule(store)
    if sched is None:
        out("no schedule set: nothing runs until you set one (the daemon does not collect counts without it)")
        out(f"  example, not a recommendation: newsfeeder counts schedule set {counts_mod.EXAMPLE_SCHEDULE}")
        return 0
    out(f"counts schedule: at {sched['at']} {sched['tz']} on {','.join(sched['weekdays'])}; last run day "
        f"{store.get_setting(counts_mod.LAST_RUN_KEY) or '-'}")
    return 0


def _lookup_purge(args, store, out):
    if args.yes and args.dry_run:
        out("error: --dry-run and --yes contradict each other")
        return 2
    symbols = args.symbols
    if not symbols:
        out("error: give at least one symbol: newsfeeder lookup purge SYMBOL... [--yes]")
        return 2
    r = lookup_mod.purge(store, symbols, apply=bool(args.yes))
    out(f"{', '.join(r.symbols)}: {len(r.candidates)} item(s) of source eodhd_news are only about these symbols; "
        f"{r.kept_shared} kept because another symbol claims them (confidence >= 0.5); other sources are never touched")
    out(f"deleted {r.deleted}" if r.applied else "dry run: nothing deleted; run again with --yes to delete")
    return 0


def _news(args, store, out):
    kw = {"limit": args.limit}
    if args.window and args.since:
        out("error: --window and --since are exclusive")
        return 2
    if args.window:
        if args.window not in WINDOWS:
            out(f"error: --window must be one of {', '.join(WINDOWS)}")
            return 2
        kw["window"] = args.window
    if args.after_id is not None:
        kw["after_id"] = args.after_id
    for name in ("since", "until", "fetched_since", "fetched_until"):
        value = getattr(args, name)
        if value:
            when = datetime.fromisoformat(value.replace("Z", "+00:00"))
            kw[name] = when if when.tzinfo else when.replace(tzinfo=timezone.utc)
    if args.source:
        kw["source"] = args.source
    if args.symbol:
        kw["ticker"] = args.symbol.upper()
    if args.list:
        kw["list_name"] = args.list.strip().lower()
        if kw["list_name"] != lists.LEGACY and lists.get_list(store, kw["list_name"]) is None:
            out(f"error: no list {kw['list_name']!r}")
            return 2
    if args.market_wide:
        if args.symbol or args.list:
            out("error: --market-wide cannot be combined with a symbol or --list")
            return 2
        kw["market_wide"] = True
    for it in store.query(**kw)["items"]:
        when = (it["published_at"] or it["fetched_at"])[:16] + ("*" if it.get("time_estimated") else " ")
        tickers = ",".join(t["ticker"] or "-" for t in it["tickers"]) or "-"
        out(f"{when} {tickers:12} [{it['source']}] {it['title']}")
    return 0


def _status(instance, store, clock, out):
    sources = settings.stored_sources(store)
    enabled = sorted(s["name"] for s in sources if s.get("enabled"))
    counts = store.source_counts()
    health = {h["source"]: h for h in store.source_health()}
    out(f"storage: {'sqlite (news.db)' if store.kind == 'sqlite' else 'postgres'}; {sum(counts.values())} items; enabled sources: {', '.join(enabled) or 'none'}")
    for name in sorted(set(counts) | set(health) | {s['name'] for s in sources}):
        h = health.get(name)
        state = "-" if h is None else ("ok" if h["ok"] else f"FAILING x{h['consecutive_failures']}")
        out(f"  {name:16} {counts.get(name, 0):>6} items  {state:12} {(h or {}).get('at', '')[:19]}  {(h or {}).get('detail') or ''}")
    if resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[1] == "placeholder":
        out("WARN: no contact set; SEC refuses agents without one: newsfeeder contact set EMAIL")
    m = market_clock.load(store)
    ph, change = market_clock.phase(clock.now(), m)
    out(f"market: {ph}, next change to {'offhours' if ph == market_clock.STANDARD else 'standard'} at "
        f"{change.astimezone(market_clock.ZoneInfo(m.tz)):%a %H:%M %Z}; "
        f"off hours sources run at most every {int(m.offhours_interval_s)}s")
    pid = daemon.read_pid(instance)
    out(f"daemon: running (pid {pid}, port {instance.port})" if pid else "daemon: not running (newsfeeder start)")
    return 0


# ---- event sink -------------------------------------------------------------------------------------------------
def _sink(args, store, out):
    """The generic event sink (sink.py): two settings and a local outbox; default off. Nothing here prints the token."""
    cmd = args.sink_cmd
    cfg = store.sink_config()
    if cmd == "set":
        url = event_sink.check_url(args.url)
        path = str(Path(args.token_file).expanduser().absolute())
        event_sink.read_token(path)                    # refuses a missing, shared or malformed file; content never shown
        a = store.set_setting(event_sink.URL_KEY, url, actor=ACTOR, reason="sink set")
        b = store.set_setting(event_sink.TOKEN_FILE_KEY, path, actor=ACTOR, reason="sink set")
        out(f"event sink on: {url} (token file {path}); facts are queued from now on (older items are not back-filled)"
            if a or b else "event sink unchanged")
        return 0
    if cmd == "off":
        store.set_setting(event_sink.URL_KEY, None, actor=ACTOR, reason="sink off")
        store.set_setting(event_sink.TOKEN_FILE_KEY, None, actor=ACTOR, reason="sink off")
        left = store.outbox_clear() if args.discard else store.outbox_status()["pending"]
        out(f"event sink off; {left} queued fact(s) " + ("discarded" if args.discard else "kept (not sent while off; --discard drops them)"))
        return 0
    if cmd == "test":
        if cfg is None:
            out("event sink is off (newsfeeder sink set --url URL --token-file PATH)")
            return 1
        ok, text = event_sink.probe(cfg)
        out(f"event sink test: {'ok' if ok else 'FAILED'} ({text}); one health request, no event sent, token not used")
        return 0 if ok else 1
    st = store.outbox_status()
    counts = f"{st['pending']} queued, {st['dropped']} dropped (cap {st['cap']}), {st['rejected']} rejected"
    if cfg is None:
        out(f"event sink: off ({counts})")
        return 0
    out(f"event sink: on, {cfg['url']}")
    out(f"  token file: {cfg['token_file']} ({event_sink.token_file_state(cfg['token_file'])})")
    out(f"  outbox: {counts}, {st['delivered']} delivered, oldest {st['oldest'] or '-'}")
    out(f"  last ok: {st['last_ok_at'] or '-'}; last error: {st['last_error'] or '-'}")
    return 0


# ---- daemon control -------------------------------------------------------------------------------------------
def _health(port) -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/health", timeout=2) as r:
            return r.status == 200
    except (urllib.error.URLError, OSError, ValueError):
        return False


def _start(instance, out):
    pid = daemon.read_pid(instance)
    if pid:
        out(f"newsfeeder already runs (pid {pid})")
        return 1
    instance.logs_dir.mkdir(parents=True, exist_ok=True)
    argv = [sys.executable, "-m", "newsfeeder", "--home", str(instance.home), "--instance", instance.name,
            "--port", str(instance.port), "run"]
    with open(instance.logfile, "ab") as log:
        proc = subprocess.Popen(argv, stdout=log, stderr=log, stdin=subprocess.DEVNULL, start_new_session=True)
    deadline = time.time() + START_WAIT_S
    while time.time() < deadline:
        if proc.poll() is not None:
            out(f"error: newsfeeder exited at start (code {proc.returncode}); see {instance.logfile}")
            return 1
        if _health(instance.port):
            out(f"newsfeeder up on 127.0.0.1:{instance.port} (pid {proc.pid})")
            return 0
        time.sleep(0.2)
    out(f"error: newsfeeder did not answer on port {instance.port} within {START_WAIT_S}s; see {instance.logfile}")
    return 1


def _stop(instance, out):
    pid = daemon.read_pid(instance)
    if pid is None:
        out("newsfeeder is not running")
        return 0
    if not daemon.is_newsfeeder_process(pid):
        out(f"error: pid {pid} in the pidfile is not a newsfeeder process; not signalled (remove {instance.pidfile} if stale)")
        return 1
    try:
        os.kill(pid, 15)
    except ProcessLookupError:
        instance.pidfile.unlink(missing_ok=True)
        out("newsfeeder is not running")
        return 0
    except PermissionError:
        out(f"error: not allowed to stop pid {pid} (another user's process)")
        return 1
    deadline = time.time() + STOP_WAIT_S
    while time.time() < deadline:
        if not daemon.pid_alive(pid):
            instance.pidfile.unlink(missing_ok=True)
            out("newsfeeder stopped")
            return 0
        time.sleep(0.2)
    out(f"error: pid {pid} did not stop within {STOP_WAIT_S}s")
    return 1


# ---- mcp ------------------------------------------------------------------------------------------------------
def _mcp(args, instance):
    """The agent tool server on stdio. stdout belongs to the protocol, so messages go to stderr."""
    from newsfeeder import mcp_server
    token_file = Path(args.token_file).expanduser() if args.token_file else instance.secrets_dir / "mcp.token"
    url = args.api_url or f"http://127.0.0.1:{instance.port}"
    try:
        return mcp_server.run_stdio(url, token_file)
    except ImportError:
        print("error: the mcp package is not installed; run: pip install -e '.[mcp]'", file=sys.stderr)
        return 1
    except SystemExit as e:
        print(f"error: {e}; create one with: newsfeeder tokens create mcp --ttl 30d --file {token_file}", file=sys.stderr)
        return 1


# ---- tokens ---------------------------------------------------------------------------------------------------
USER_RE = re.compile(r"^[a-z][a-z0-9_-]{0,23}\Z")


def _check_token_path(path):
    """Refuse `..` and a symlink in any existing ancestor (the path is judged without following links)."""
    if ".." in path.parts:
        raise ValueError(f"{path} contains '..'; give the real path")
    path = Path(os.path.abspath(path))
    for anc in [path.parent, *path.parent.parents]:
        if os.path.islink(anc):
            raise ValueError(f"{anc} is a symlink; give the real directory")
    return path


def _make_parents(parent):
    """Create the missing ancestors one by one, each 0700 whatever the umask (existing ones are left as they are)."""
    for d in reversed([a for a in [parent, *parent.parents] if not a.exists()]):
        d.mkdir(mode=0o700)
        os.chmod(d, 0o700)


def _deliver_to(path, state, what):
    """The `deliver` callback shared by create and rotate: write the token to a new 0600 file (no link, fsynced) and record
    in `state` the token it carried and whether this call created the file."""
    def deliver(token):
        try:
            _make_parents(path.parent)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            state["created"] = True
            with os.fdopen(fd, "w") as f:
                f.write(token + "\n")
                f.flush()
                os.fsync(f.fileno())
        except OSError as e:
            raise ValueError(f"cannot write {path}: {e.strerror or e}; {what}") from None
        state["token"] = token
        state["delivered"] = True
    return deliver


def _settle(auth, path, state, e, committed):
    """A create/rotate raised after the file may have been written. `committed(token)` says, from a clean read, whether the
    delivered token is in the database: True, False, or raises (unknown). The file is removed only when nothing was delivered
    or the token is proven not to have committed; in doubt it is kept. Never returns: re-raises or raises ValueError."""
    if state["created"]:
        proven_absent = not state["delivered"]
        probe_interrupt = None
        if state["delivered"]:
            try:
                auth.end_failed_transaction()          # a failed COMMIT can leave the transaction open and its rows readable
                proven_absent = committed(state["token"]) is False
            except Exception:
                proven_absent = False
            except BaseException as intr:              # Ctrl-C / SystemExit during the probe: keep the file, propagate it
                proven_absent = False
                probe_interrupt = intr
        if probe_interrupt is not None:
            print(f"commit outcome unknown: the new secret file was kept at {path}", file=sys.stderr)
            raise probe_interrupt
        if proven_absent:
            path.unlink(missing_ok=True)
        elif isinstance(e, Exception):
            raise ValueError(f"the commit outcome is unknown ({type(e).__name__}); the file was kept at {path}") from None
        else:                                           # Ctrl-C / SystemExit keep their meaning; only warn, then propagate
            print(f"commit outcome unknown: the new secret file was kept at {path}", file=sys.stderr)
    raise e


def _create_to_file(auth, name, scopes, ttl, file):
    """Create a token and write its secret only to `file` (new, mode 600, no link, fsynced), inside the creation's transaction:
    a failed write commits nothing. The file is removed only if this call created it and the token is known not to have
    committed (decided by the delivered token id after rolling back any open transaction); otherwise it is kept."""
    if not file or not file.strip():
        raise ValueError("--file needs a path")
    path = _check_token_path(Path(file).expanduser())
    if os.path.lexists(path):
        raise ValueError(f"{path} already exists; remove it first or rotate the token")
    state = {"created": False, "delivered": False}

    def committed(token):
        parsed = _parse_token(token)
        if parsed is None:
            raise ValueError("unparseable delivered token")
        return parsed[0] in {t.id for t in auth.list()}     # any row with this id: committed (even if revoked since)

    try:
        auth.create(name, scopes, ttl=ttl, deliver=_deliver_to(path, state, "no token was created"))
    except BaseException as e:
        _settle(auth, path, state, e, committed)
    return str(path)


def _rotate_to_file(auth, name, grace, file):
    """Rotate and write the new secret only to `file`: new, mode 600, no link, fsynced, inside the rotation's transaction.
    The file is unlinked only if this call created it and the rotation is known not to have committed (decided by the
    delivered secret's hash after rolling back any open transaction). Returns the path."""
    if not file or not file.strip():
        raise ValueError("--file needs a path")
    path = _check_token_path(Path(file).expanduser())
    if os.path.lexists(path):
        raise ValueError(f"{path} already exists (or is a link); remove it first")
    old_hash = auth._get(name)["secret_hash"]
    state = {"created": False, "delivered": False}

    def committed(token):
        parsed = _parse_token(token)
        if parsed is None:
            raise ValueError("unparseable delivered token")
        live = auth._get(parsed[0])["secret_hash"]
        if live == _sha(parsed[1]):
            return True
        if live == old_hash:
            return False
        raise ValueError("secret changed by someone else")   # unknown: keep the file

    try:
        auth.rotate(name, grace, deliver=_deliver_to(path, state, "no rotation was made"))
    except BaseException as e:
        _settle(auth, path, state, e, committed)
    return str(path)


def _tokens(args, instance, clock, out):
    if args.tokens_cmd == "audit" and (args.json != (args.user is not None) or
                                       (args.user is not None and (args.failed or args.limit is not None))):
        out("usage error: tokens audit: --user NAME and --json go together, and not with --failed or --limit")
        return 2
    if args.tokens_cmd == "create" and not (args.ttl or "").strip():
        out("usage error: tokens create needs --ttl (for example --ttl 30d, maximum 90d)")
        return 2
    store = dbconfig.open_store(instance, clock) if dbconfig.resolve(instance).kind == "postgres" else None
    auth = dbconfig.open_auth(instance, store, clock) if store else AuthStore(instance.auth_db, clock)
    try:
        cmd = args.tokens_cmd
        if cmd == "create":
            if args.file is not None:
                path = _create_to_file(auth, args.name, args.scopes, args.ttl, args.file)
                out(f"token {args.name} written to {path} (mode 600); it is not shown")
            else:
                _, token = auth.create(args.name, args.scopes, ttl=args.ttl)
                out(token)
                out("this is the only time the token is shown; give it to the reader as a Bearer token", )
        elif cmd == "list":
            now = clock.now()
            for t in auth.list():
                out(f"{t.name:20} {t.id} {t.status(now):8} scopes={','.join(t.scopes)} expires={t.expires_at:%Y-%m-%d} calls={t.call_count}")
        elif cmd == "revoke":
            out(f"revoked {auth.revoke(args.name)}")
        elif cmd == "rotate":
            grace = parse_ttl(args.grace) if args.grace else timedelta(0)
            if args.file is None:
                _, token = auth.rotate(args.name, grace)
                out(token)
            else:
                out(_rotate_to_file(auth, args.name, grace, args.file))
        elif args.json:
            if not USER_RE.match(args.user):
                raise ValueError("bad user name: lowercase letter first, then letters, digits, '-' or '_', max 24")
            now = clock.now()
            rows = [{"name": t.name, "status": t.status(now), "expires": t.expires_at.isoformat(), "calls": t.call_count,
                     "last_used": t.last_used_at.isoformat() if t.last_used_at else None}
                    for t in auth.list() if t.name.startswith(args.user + ".")]
            out(json.dumps(rows))
        else:
            for r in auth.audit(failed_only=args.failed, limit=50 if args.limit is None else args.limit):
                out(f"{r.at:%Y-%m-%d %H:%M:%S} {r.event:8} {'ok ' if r.ok else 'DENY'} {r.name or '-':16} {r.detail}")
        return 0
    finally:
        auth.close()
        if store is not None:
            store.close()


# ---- parser ---------------------------------------------------------------------------------------------------
def build_parser():
    p = argparse.ArgumentParser(prog="newsfeeder", description="Financial news feeder: crawl, store and serve news.")
    p.add_argument("--home", help="data directory (default: NEWSFEEDER_HOME or ~/.newsfeeder)")
    p.add_argument("--instance", help="data set name (default: NEWSFEEDER_INSTANCE or 'default')")
    p.add_argument("--port", type=int, help="API port (default: NEWSFEEDER_PORT, else 8701; 8801 for instance 'live')")
    fs = p.add_subparsers(dest="cmd")
    fs.add_parser("run", help="run the daemon in the foreground (the default)")
    fs.add_parser("start", help="start the daemon in the background")
    fs.add_parser("stop", help="stop the background daemon")
    s = fs.add_parser("sources", help="list, enable or disable news sources (none is enabled by default)")
    ss = s.add_subparsers(dest="sources_cmd", required=True)
    ss.add_parser("list", help="stored sources and the shipped examples")
    ss.add_parser("examples", help="the shipped examples as tab-separated lines (name, adapter, host, example interval, needs); used by setup.sh")
    en = ss.add_parser("enable", help="enable (and adopt, for an example) a source; you give the interval")
    en.add_argument("name")
    en.add_argument("--interval", type=float, help="seconds between fetches (required, no default)")
    ss.add_parser("disable", help="stop crawling a source").add_argument("name")
    d = fs.add_parser("domains", help="the crawler's domain allow-list")
    ds = d.add_subparsers(dest="domains_cmd", required=True)
    ds.add_parser("list")
    ds.add_parser("allow").add_argument("host")
    ds.add_parser("deny").add_argument("host")
    w = fs.add_parser("watch", help="the symbols the ticker tagger looks for")
    ws = w.add_subparsers(dest="watch_cmd", required=True)
    ws.add_parser("list")
    wa = ws.add_parser("add", help="watch SYMBOL, optionally with company names")
    wa.add_argument("symbol")
    wa.add_argument("names", nargs="*", metavar="NAME")
    ws.add_parser("rm").add_argument("symbol")
    ls = fs.add_parser("lists", help="named ticker lists (favorites, portfolios, semis, ...); CLI-only, the API reads them")
    lss = ls.add_subparsers(dest="lists_cmd", required=True)
    lss.add_parser("list", help="every list with its symbol count (`default` = the legacy watchlist)")
    lsh = lss.add_parser("show", help="members of a list (and the other lists each is in)")
    lsh.add_argument("name")
    lsh.add_argument("--history", action="store_true", help="include removed members")
    lc = lss.add_parser("create")
    lc.add_argument("name")
    lc.add_argument("--description")
    lss.add_parser("rm", help="remove a list (history and news are kept)").add_argument("name")
    lr = lss.add_parser("rename")
    lr.add_argument("name")
    lr.add_argument("new")
    for cmd_name, hlp in (("add", "add symbols to a list"), ("remove", "remove symbols from a list (history kept)")):
        la = lss.add_parser(cmd_name, help=hlp)
        la.add_argument("name")
        la.add_argument("symbols", nargs="+", metavar="SYMBOL")
    lss.add_parser("adopt-watch", help="move the legacy watchlist into a list (idempotent)").add_argument("name")
    lss.add_parser("export", help="print the symbols, one per line").add_argument("name")
    li = lss.add_parser("import", help="add symbols from a file or stdin (one per line; all-or-nothing)")
    li.add_argument("name")
    li.add_argument("file", nargs="?", help="file, or - / omitted for stdin")
    nm = fs.add_parser("names", help="company names the ticker tagger matches (none shipped)")
    nms = nm.add_subparsers(dest="names_cmd", required=True)
    nms.add_parser("list", help="each watched symbol with its names; flags symbols with none")
    st = nms.add_parser("set", help="replace the names of SYMBOL (and watch it)")
    st.add_argument("symbol")
    st.add_argument("names", nargs="+", metavar="NAME")
    nms.add_parser("rm", help="remove the names of SYMBOL").add_argument("symbol")
    ct = fs.add_parser("contact", help="the address sent to SEC in the User-Agent")
    cts = ct.add_subparsers(dest="contact_cmd", required=True)
    cts.add_parser("show")
    cts.add_parser("set").add_argument("email")
    c = fs.add_parser("crawl", help="fetch every enabled source now")
    c.add_subparsers(dest="crawl_cmd", required=True).add_parser("once")
    lk = fs.add_parser("lookup", help="ONE explicit EODHD news retrieval of one ticker, stored; `list` shows past lookups, `purge` removes them")
    lk.add_argument("symbol", help="a US ticker (AAPL, BRK.B), or the word `list` or `purge`")
    lk.add_argument("symbols", nargs="*", help="with `purge`: the symbols")
    lk.add_argument("--limit", type=int, help=f"items to fetch, 1-{lookup_mod.MAX_LIMIT} (default {lookup_mod.DEFAULT_LIMIT})")
    lk.add_argument("--dry-run", action="store_true", help="with `purge`: only count (the default)")
    lk.add_argument("--yes", action="store_true", help="with `purge`: really delete")
    lk.add_argument("--json", action="store_true", dest="as_json", help="print the lookup result as one JSON object")
    cn = fs.add_parser("counts", help="daily EODHD news mention counts of the list `news_intensity` (vendor counts, not relevance)")
    cns = cn.add_subparsers(dest="counts_cmd", required=True)
    cb = cns.add_parser("backfill", help="fetch the last N days (rows are marked retro; idempotent); default symbols: the list")
    cb.add_argument("--days", type=int, required=True, help=f"1-{counts_mod.MAX_BACKFILL_DAYS}")
    cb.add_argument("symbols", nargs="*", metavar="SYMBOL")
    cns.add_parser("collect", help=f"one run now over the list, last {counts_mod.COLLECT_DAYS} days (what the schedule calls)")
    csh = cns.add_parser("show", help="stored counts, latest version per day, with flags")
    csh.add_argument("symbols", nargs="+", metavar="SYMBOL")
    csh.add_argument("--from", dest="day_from", help="first day YYYY-MM-DD")
    csh.add_argument("--to", dest="day_to", help="last day YYYY-MM-DD")
    csh.add_argument("--as-of", help="ISO time with zone: the versions known then")
    csc = cns.add_parser("schedule", help="when the daemon collects (no default: nothing runs until set)")
    css = csc.add_subparsers(dest="schedule_cmd", required=True)
    cse = css.add_parser("set", help=f"for example (example, not a recommendation): {counts_mod.EXAMPLE_SCHEDULE}")
    cse.add_argument("--at", required=True, help="HH:MM")
    cse.add_argument("--tz", required=True, help="IANA zone")
    cse.add_argument("--weekdays", required=True, help="mon-fri or mon,wed,fri")
    css.add_parser("show")
    css.add_parser("clear")
    er = fs.add_parser("eodhd-refresh", help="scheduled EODHD ticker news refresh (1h business hours, 6h weekends/holidays)")
    ers = er.add_subparsers(dest="refresh_cmd", required=True)
    ere = ers.add_parser("set", help="enable and configure the recurring EODHD ticker news refresh")
    ere.add_argument("--list", dest="list_name", default=eodhd_schedule.DEFAULT_LIST, help="ticker list name (default: universe)")
    ere.add_argument("--limit", type=int, default=eodhd_schedule.DEFAULT_LIMIT, help=f"articles per ticker (1-{lookup_mod.MAX_LIMIT})")
    ere.add_argument("--business-interval", type=int, default=eodhd_schedule.DEFAULT_BUSINESS_INTERVAL_S, help="seconds during market standard window (default: 3600)")
    ere.add_argument("--off-interval", type=int, default=eodhd_schedule.DEFAULT_OFF_INTERVAL_S, help="seconds off-hours / weekends / holidays (default: 21600)")
    ers.add_parser("show", help="show current schedule, market phase, and last run")
    ers.add_parser("disable", help="disable recurring EODHD ticker news refresh")
    ers.add_parser("run", help="run one refresh pass now")
    n = fs.add_parser("news", help="latest stored news, newest first")
    n.add_argument("symbol", nargs="?")
    n.add_argument("--window", help=f"one of {', '.join(WINDOWS)}")
    n.add_argument("--since", help="ISO time (exclusive with --window)")
    n.add_argument("--until", help="ISO time")
    n.add_argument("--fetched-since", help="ISO time: items stored at or after it (not the publication time)")
    n.add_argument("--fetched-until", help="ISO time: items stored at or before it")
    n.add_argument("--after-id", type=int, help="items with a larger id, oldest first (ingest cursor)")
    n.add_argument("--source")
    n.add_argument("--list", help="only items tagged with a current member of this list")
    n.add_argument("--market-wide", action="store_true", help="only items with no ticker (Fed, Treasury, SEC, ECB, ...)")
    n.add_argument("--limit", type=int, default=20)
    sk = fs.add_parser("sink", help="event sink: publish facts (ids, times, URLs, symbols) to one loopback URL; default off")
    sks = sk.add_subparsers(dest="sink_cmd", required=True)
    ske = sks.add_parser("set", help="turn the sink on (validated first; the token file is read at send time, never stored)")
    ske.add_argument("--url", required=True, help="http://127.0.0.1:PORT/v1 (loopback IP only)")
    ske.add_argument("--token-file", required=True, help="file holding one token (mode 600)")
    skf = sks.add_parser("off", help="turn the sink off: nothing queued or sent")
    skf.add_argument("--discard", action="store_true", help="also delete the facts still queued")
    sks.add_parser("status", help="settings and outbox counters (no secrets)")
    sks.add_parser("test", help="check the receiver and the token without publishing anything")
    mk = fs.add_parser("market", help="market clock: standard speed in the trading window, slower off hours (news is never paused)")
    mks = mk.add_subparsers(dest="market_cmd", required=True)
    mks.add_parser("show", help="settings, current phase and next change")
    ms = mks.add_parser("set", help="change any of the values (validated first)")
    ms.add_argument("--tz", help="IANA zone of the market, e.g. America/New_York (DST-aware)")
    ms.add_argument("--open", help="session open, HH:MM in that zone")
    ms.add_argument("--close", help="session close, HH:MM in that zone")
    ms.add_argument("--lead-minutes", type=int, help="minutes before open when standard speed resumes")
    ms.add_argument("--offhours-interval", type=float, help="seconds between fetches off hours (never faster than a source's own)")
    mh = mks.add_parser("holidays", help="full holidays and early closes").add_subparsers(dest="holidays_cmd", required=True)
    mh.add_parser("list", help="the list in force")
    mh.add_parser("examples", help="the shipped list")
    mha = mh.add_parser("add", help="add or replace a date (the first change copies the shipped examples into your list)")
    mha.add_argument("date", help="YYYY-MM-DD")
    mha.add_argument("--kind", required=True, choices=["closed", "early"])
    mha.add_argument("--close", help="early close time HH:MM (for --kind early)")
    mha.add_argument("--name")
    mh.add_parser("rm", help="remove a date").add_argument("date")
    mh.add_parser("reset", help="drop your list; the shipped examples apply again")
    fs.add_parser("status", help="item counts, source health, daemon state")
    m = fs.add_parser("mcp", help="MCP tool server on stdio for agents (read-only, needs the [mcp] extra)")
    m.add_argument("--token-file", default=None, help="file holding one API token (default: <home>/secrets/mcp.token)")
    m.add_argument("--api-url", default=None, help="REST base URL (default: http://127.0.0.1:<instance port>)")
    db = fs.add_parser("db", help="storage backend: PostgreSQL (default) or SQLite; status, switch, copy").add_subparsers(dest="db_cmd", required=True)
    db.add_parser("status", help="the active backend and where the choice comes from (never the password)")
    du = db.add_parser("use", help="switch backend; takes effect on the next daemon/API/MCP start")
    du.add_argument("backend", choices=list(dbconfig.KINDS))
    dsn = du.add_mutually_exclusive_group()
    dsn.add_argument("--dsn-stdin", action="store_true", help="postgres: read the connection string from stdin and keep it in <home>/secrets (mode 600)")
    dsn.add_argument("--dsn-file", help="postgres: copy the connection string from this file into <home>/secrets (mode 600)")
    du.add_argument("--no-check", action="store_true", help="do not test the connection first")
    dt = db.add_parser("test", help="connect to PostgreSQL and report; stores nothing")
    dt.add_argument("--dsn-stdin", action="store_true", help="test the connection string on stdin instead of the configured one")
    dp = db.add_parser("prepare", help="optional PostgreSQL setup, only what you ask for and the server permits")
    dp.add_argument("--dsn-stdin", action="store_true")
    dp.add_argument("--create-database", action="store_true", help="create the database named in the connection string if it is missing")
    dm = db.add_parser("migrate", help="verified copy of all data to the other backend; the source stays untouched")
    dm.add_argument("--from", dest="src", required=True, choices=list(dbconfig.KINDS))
    dm.add_argument("--to", dest="dst", required=True, choices=list(dbconfig.KINDS))
    dm.add_argument("--replace-target", action="store_true", help="the target may hold rows: empty its tables first")
    t = fs.add_parser("tokens", help="API tokens for the readers of the REST API")
    ts = t.add_subparsers(dest="tokens_cmd", required=True)
    tc = ts.add_parser("create", help="create a token (shown once)")
    tc.add_argument("name")
    tc.add_argument("--scopes", default="read:untrusted", help="comma list; default read:untrusted")
    tc.add_argument("--ttl", help="required, for example 30d (maximum 90d)")
    tc.add_argument("--file", help="write the token to this new file (mode 600) instead of printing it")
    ts.add_parser("list")
    ts.add_parser("revoke").add_argument("name")
    tr = ts.add_parser("rotate", help="new secret for an existing token")
    tr.add_argument("name")
    tr.add_argument("--grace", help="keep the old secret valid for this long, for example 1h (maximum 1d)")
    tr.add_argument("--file", help="write the new secret to this new file (mode 600) instead of printing it")
    ta = ts.add_parser("audit", help="the token audit log")
    ta.add_argument("--failed", action="store_true")
    ta.add_argument("--limit", type=int, default=None, help="default 50")
    ta.add_argument("--user", help="with --json: the tokens named NAME.<service> instead of the log (never a secret)")
    ta.add_argument("--json", action="store_true", help="with --user: a JSON list (no --failed/--limit)")
    return p


def main(argv=None, out=lambda text="": print(text, flush=True), *, clock=None, fetcher=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        instance = config.get_instance(args.instance, args.home, args.port)
    except ConfigError as e:
        out(f"error: {e}")
        return 1
    if args.cmd in (None, "run"):
        return daemon.run_with_pidfile(instance, out)
    try:
        return run(args, instance, out=out, clock=clock, fetcher=fetcher)
    except BrokenPipeError:        # output piped to `head` and the reader left: stop quietly, no traceback
        try:
            os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())     # so the flush at exit cannot fail either
        except (OSError, ValueError, AttributeError):
            pass
        return 0
