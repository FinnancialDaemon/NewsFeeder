"""Ticker lists: named groups of symbols the user watches, stored in `news.db` and changed only at the CLI.

A **list** is a plain named set of symbols (`favorites`, `portfolios`, `semis`, ...). One ticker may be in several lists.
There are no levels here (unlike the price feeder): a list only says which tickers the user cares about.

Dedupe rule: the watched set used by the tagger and by the per-ticker company/symbol feeds is the UNION of the legacy flat
watchlist setting and the active members of every list, each symbol once, however many lists hold it. So an item is tagged
once per symbol and a per-ticker feed is requested once per symbol. Removing a member keeps its row (`removed_at`);
removing a list or a member never deletes stored news.

The legacy flat watchlist (`newsfeeder watch ...`) keeps working and is shown here as the reserved read-only list
`default`; `adopt_watch` moves it into a real list (manual, idempotent).

Mechanism vs politics: which lists exist and what is in them is the user's choice. Nothing is shipped or adopted.
"""
import re

from newsfeeder import settings
from newsfeeder.errors import NewsFeederError
from newsfeeder.fetch import check_symbol
from newsfeeder.store import fmt_time

NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}\Z")
LEGACY = "default"        # reserved name of the legacy flat watchlist


class ListsError(NewsFeederError):
    """A refused change to lists; the message says why."""


def _name(value: str) -> str:
    name = (value or "").strip().lower()
    if not NAME_RE.match(name):
        raise ListsError("list name must be 1-32 characters: a letter, then lowercase letters, digits, '-' or '_'")
    return name


def _now(store) -> str:
    return fmt_time(store.clock.now())


def _audit(store, actor, reason, subject, old, new) -> None:
    if not actor or not reason:
        raise ValueError("a change needs an actor and a reason")
    store.db.execute("INSERT INTO lists_history (at, actor, reason, subject, old_value, new_value) VALUES (?,?,?,?,?,?)",
                     (_now(store), actor, reason, subject, old, new))


def history(store, limit: int = 100) -> list[dict]:
    with store._lock:
        return [dict(r) for r in store.db.execute("SELECT * FROM lists_history ORDER BY id DESC LIMIT ?", (int(limit),))]


# ---- reading ---------------------------------------------------------------------------------------------------------
def _legacy_row(store) -> dict | None:
    if not settings.stored_watch(store):
        return None
    return {"name": LEGACY, "description": "the flat watchlist (newsfeeder watch ...)", "created_at": None, "legacy": True}


def get_list(store, name: str) -> dict | None:
    if name == LEGACY:
        return _legacy_row(store)
    with store._lock:
        r = store.db.execute("SELECT * FROM lists WHERE name=?", (name,)).fetchone()
    return {**dict(r), "legacy": False} if r else None


def list_lists(store) -> list[dict]:
    with store._lock:
        rows = [{**dict(r), "legacy": False} for r in store.db.execute("SELECT * FROM lists ORDER BY name")]
    legacy = _legacy_row(store)
    return sorted(rows + ([legacy] if legacy else []), key=lambda r: r["name"])


def members(store, name: str, history: bool = False) -> list[dict]:
    """Active members (symbol, added_at, removed_at None), sorted; with `history` also the removed ones."""
    if name == LEGACY:
        return [{"symbol": s, "added_at": None, "removed_at": None} for s in settings.stored_watch(store)]
    sql = "SELECT symbol, added_at, removed_at FROM list_members WHERE list=?" + ("" if history else " AND removed_at IS NULL")
    with store._lock:
        return [dict(r) for r in store.db.execute(sql + " ORDER BY symbol, id", (name,))]


def list_symbols(store, name: str) -> list[str]:
    return sorted({m["symbol"] for m in members(store, name)})


def member_symbols(store) -> list[str]:
    """Active members of every real list, each symbol once."""
    with store._lock:
        return [r["symbol"] for r in store.db.execute(
            "SELECT DISTINCT m.symbol FROM list_members m JOIN lists l ON l.name=m.list "
            "WHERE m.removed_at IS NULL ORDER BY m.symbol")]


def watched_symbols(store) -> list[str]:
    """The effective watched set: legacy watchlist UNION all list members, sorted, each symbol once."""
    return sorted(set(settings.stored_watch(store)) | set(member_symbols(store)))


def lists_of(store, symbol: str) -> list[str]:
    """Names of the lists holding `symbol` now (`default` included when it is in the legacy watchlist)."""
    with store._lock:
        found = [r["list"] for r in store.db.execute(
            "SELECT DISTINCT list FROM list_members WHERE symbol=? AND removed_at IS NULL ORDER BY list", (symbol,))]
    if symbol in settings.stored_watch(store):
        found.append(LEGACY)
    return sorted(found)


# ---- changing (CLI only) ---------------------------------------------------------------------------------------------
def _require_list(store, name):
    if name == LEGACY:
        raise ListsError("'default' is the legacy flat watchlist: change it with 'watch add|rm', or move it with "
                         "'lists adopt-watch NAME'")
    if get_list(store, name) is None:
        raise ListsError(f"no list {name!r}")


def create_list(store, name, description="", *, actor, reason) -> dict:
    name = _name(name)
    if name == LEGACY:
        raise ListsError("'default' is reserved for the legacy watchlist")
    with store._lock, store.db:
        if get_list(store, name):
            raise ListsError(f"list {name!r} already exists")
        store.db.execute("INSERT INTO lists (name, description, created_at) VALUES (?,?,?)", (name, description, _now(store)))
        _audit(store, actor, reason, f"list:{name}", None, "created")
    return get_list(store, name)


def remove_list(store, name, *, actor, reason) -> None:
    """Deletes the list; its members are soft-removed (rows kept with removed_at). Stored news stays."""
    _require_list(store, name)
    with store._lock, store.db:
        last = [m["symbol"] for m in members(store, name)]
        store.db.execute("UPDATE list_members SET removed_at=? WHERE list=? AND removed_at IS NULL", (_now(store), name))
        store.db.execute("DELETE FROM lists WHERE name=?", (name,))
        _audit(store, actor, reason, f"list:{name}", ",".join(last), None)


def rename_list(store, old, new, *, actor, reason) -> None:
    _require_list(store, old)
    new = _name(new)
    if new == LEGACY:
        raise ListsError("'default' is reserved for the legacy watchlist")
    with store._lock, store.db:
        if get_list(store, new):
            raise ListsError(f"list {new!r} already exists")
        store.db.execute("UPDATE lists SET name=? WHERE name=?", (new, old))
        store.db.execute("UPDATE list_members SET list=? WHERE list=?", (new, old))   # history follows the new name
        _audit(store, actor, reason, f"list:{old}", old, new)


def add_members(store, name, symbols, *, actor, reason) -> list[str]:
    """Add symbols (all validated first); returns the ones that were new to the list."""
    _require_list(store, name)
    syms = list(dict.fromkeys(check_symbol(s) for s in symbols))
    with store._lock, store.db:
        have = {m["symbol"] for m in members(store, name)}
        new = [s for s in syms if s not in have]
        stamp = _now(store)
        for s in new:
            store.db.execute("INSERT INTO list_members (list, symbol, added_at) VALUES (?,?,?)", (name, s, stamp))
        if new:
            _audit(store, actor, reason, f"list:{name}", None, "add " + " ".join(new))
    return new


def remove_members(store, name, symbols, *, actor, reason) -> list[str]:
    """Soft-remove: sets removed_at and keeps the row. A symbol that is not a member is an error (nothing changes)."""
    _require_list(store, name)
    syms = list(dict.fromkeys(check_symbol(s) for s in symbols))
    with store._lock, store.db:
        have = {m["symbol"] for m in members(store, name)}
        missing = [s for s in syms if s not in have]
        if missing:
            raise ListsError(f"{', '.join(missing)}: not in list {name!r}")
        stamp = _now(store)
        for s in syms:
            store.db.execute("UPDATE list_members SET removed_at=? WHERE list=? AND symbol=? AND removed_at IS NULL",
                             (stamp, name, s))
        _audit(store, actor, reason, f"list:{name}", "remove " + " ".join(syms), None)
    return syms


def adopt_watch(store, name, *, actor, reason) -> list[str]:
    """Move the legacy flat watchlist into list `name` (created when absent) and empty the legacy setting. Idempotent:
    an empty legacy watchlist moves nothing and returns []. Company names are kept (they are per symbol)."""
    watch = settings.stored_watch(store)
    name = _name(name)
    if name == LEGACY:
        raise ListsError("choose a real list name")
    if not watch:
        return []
    if get_list(store, name) is None:
        create_list(store, name, "moved from the legacy watchlist", actor=actor, reason=reason)
    add_members(store, name, watch, actor=actor, reason=reason)
    store.set_setting(settings.WATCH_KEY, [], actor=actor, reason=f"lists adopt-watch {name}")
    return watch


def parse_symbols(text: str) -> list[str]:
    """Symbols from exported text: one per line (commas and spaces also separate); '#' starts a comment. All are
    validated before any is returned, so an import is all-or-nothing."""
    out = []
    for line in (text or "").splitlines():
        line = line.split("#", 1)[0]
        out += [t for t in re.split(r"[\s,]+", line) if t]
    try:
        return list(dict.fromkeys(check_symbol(t) for t in out))
    except NewsFeederError as e:
        raise ListsError(f"{e}; nothing was imported") from None
