"""Scheduled EODHD ticker news refresh (`newsfeeder eodhd-refresh`).

Mechanism only: disabled until configured in `news.db` (`eodhd_news.schedule`). Keeps `EodhdNewsAdapter` out of `sources.ADAPTERS`
and `EXAMPLE_SOURCES` so generic crawler behavior and one-time `lookup` semantics stay untouched.

Schedule semantics reuse `market.py`:
- During `market.STANDARD` (weekday non-holiday trading window `open - lead .. close`/early-close in `market.tz`):
  refreshes every `business_interval_s` (default 3600s = 1 hour).
- During `market.OFFHOURS` (weekends, full holidays, and weekday outside the standard window):
  refreshes every `off_interval_s` (default 21600s = 6 hours).

Index/non-US symbols (e.g. `_VIX`) are skipped safely via `lookup.eodhd_code` without failing the run.
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone

from newsfeeder import lists as lists_mod
from newsfeeder import lookup
from newsfeeder import market as market_clock
from newsfeeder import settings
from newsfeeder.errors import ConfigError, FeedError, MAX_INTERVAL_S
from newsfeeder.sources import EODHD_HOST, EODHD_SOURCE, EodhdNewsAdapter, Request
from newsfeeder.tagging import tag_item

SCHEDULE_KEY = "eodhd_news.schedule"
LAST_RUN_KEY = "eodhd_news.last_run_at"
HEALTH_SOURCE = "eodhd_news_refresh"
DEFAULT_LIST = "universe"
DEFAULT_LIMIT = 20
DEFAULT_BUSINESS_INTERVAL_S = 3600     # 1 hour
DEFAULT_OFF_INTERVAL_S = 21600         # 6 hours
MIN_INTERVAL_S = 60


def _check_interval(val, name: str) -> int:
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not MIN_INTERVAL_S <= val <= MAX_INTERVAL_S:
        raise FeedError(f"{name} must be a number of seconds from {MIN_INTERVAL_S} to {int(MAX_INTERVAL_S)}")
    return int(val)


def make_schedule(
    *,
    enabled: bool = True,
    list_name: str = DEFAULT_LIST,
    limit: int = DEFAULT_LIMIT,
    business_interval_s: float = DEFAULT_BUSINESS_INTERVAL_S,
    off_interval_s: float = DEFAULT_OFF_INTERVAL_S,
) -> dict:
    name = (list_name or "").strip().lower()
    if not name or not lists_mod.NAME_RE.match(name):
        raise FeedError("list name must be 1-32 characters: a letter, then lowercase letters, digits, '-' or '_'")
    limit = lookup.check_limit(int(limit))
    biz = _check_interval(business_interval_s, "business_interval_s")
    off = _check_interval(off_interval_s, "off_interval_s")
    return {
        "enabled": bool(enabled),
        "list": name,
        "limit": limit,
        "business_interval_s": biz,
        "off_interval_s": off,
    }


def get_schedule(store) -> dict | None:
    raw = store.get_setting(SCHEDULE_KEY)
    if not isinstance(raw, dict):
        return None
    try:
        return make_schedule(
            enabled=raw.get("enabled", True),
            list_name=raw.get("list", DEFAULT_LIST),
            limit=raw.get("limit", DEFAULT_LIMIT),
            business_interval_s=raw.get("business_interval_s", DEFAULT_BUSINESS_INTERVAL_S),
            off_interval_s=raw.get("off_interval_s", DEFAULT_OFF_INTERVAL_S),
        )
    except (FeedError, TypeError, ValueError):
        return None


def set_schedule(store, schedule: dict, *, actor: str) -> bool:
    return store.set_setting(SCHEDULE_KEY, schedule, actor=actor, reason="eodhd-refresh set")


def disable_schedule(store, *, actor: str) -> bool:
    cur = get_schedule(store)
    if cur is None:
        return False
    cur["enabled"] = False
    return store.set_setting(SCHEDULE_KEY, cur, actor=actor, reason="eodhd-refresh disable")


def interval_for(now: datetime, schedule: dict, market_settings: market_clock.MarketSettings) -> tuple[str, int]:
    """Return (phase, interval_s) for `now`: STANDARD -> business_interval_s, OFFHOURS -> off_interval_s."""
    ph, _ = market_clock.phase(now, market_settings)
    return ph, int(schedule["business_interval_s"] if ph == market_clock.STANDARD else schedule["off_interval_s"])


def _parse_last_run(store) -> datetime | None:
    val = store.get_setting(LAST_RUN_KEY)
    if not isinstance(val, str) or not val:
        return None
    try:
        dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def due(store, now: datetime, market_settings: market_clock.MarketSettings | None = None) -> bool:
    sched = get_schedule(store)
    if not sched or not sched["enabled"]:
        return False
    last = _parse_last_run(store)
    if last is None:
        return True
    ms = market_settings if market_settings is not None else market_clock.load(store)
    _, interval_s = interval_for(now, sched, ms)
    return (now - last).total_seconds() >= interval_s


def mark_ran(store, now: datetime) -> None:
    stamp = now.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    store.set_setting(LAST_RUN_KEY, stamp, actor="daemon:eodhd-refresh", reason="eodhd-refresh ran")


def list_symbols(store, list_name: str) -> tuple[list[str], list[str]]:
    """(supported_symbols, skipped_symbols) from active members of `list_name` (or legacy watchlist if `default`)."""
    members = lists_mod.list_symbols(store, list_name) if lists_mod.get_list(store, list_name) else []
    ok, skipped = [], []
    for s in members:
        try:
            ok.append(lookup.eodhd_code(s)[0])
        except FeedError:
            skipped.append(s)
    return sorted(set(ok)), skipped


@dataclass
class RefreshReport:
    list_name: str
    symbols: int = 0
    requests: int = 0
    new: int = 0
    duplicate: int = 0
    skipped: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def refresh(store, fetcher, *, list_name: str = DEFAULT_LIST, limit: int = DEFAULT_LIMIT, token: str, clock=None) -> RefreshReport:
    """Fetch recent EODHD news once for each supported ticker in `list_name`. Skips index symbols like `_VIX`."""
    clock = clock or store.clock
    limit = lookup.check_limit(limit)
    syms, skipped = list_symbols(store, list_name)
    rep = RefreshReport(list_name=list_name, symbols=len(syms), skipped=skipped)
    if not syms:
        return rep
    try:
        fetcher.check_domain(EodhdNewsAdapter.BASE)
    except FeedError:
        raise FeedError(f"domain not allowed: {EODHD_HOST}; allow it first with: {lookup.ALLOW_COMMAND}") from None
    watch = settings.watchlist_names(store)
    adapter = EodhdNewsAdapter()
    for sym in syms:
        canonical, code = lookup.eodhd_code(sym)
        (req,) = adapter.requests({"code": code, "limit": limit, "api_token": token}, [])
        rep.requests += 1
        try:
            resp = fetcher.fetch(Request(req.url, req.params, req.headers))
            raw = adapter.parse(req, resp.text, EODHD_SOURCE)
        except FeedError as e:
            rep.errors.append(f"{canonical}: {lookup._fail_text(e, token)}")
            continue
        except Exception as e:  # noqa: BLE001 - isolate one ticker failure
            rep.errors.append(f"{canonical}: {type(e).__name__}")
            continue
        for it in raw:
            tags = lookup.tags_for(canonical, (it.provider_meta or {}).get("symbols"))
            tags += [t for t in tag_item(it.title, it.body, [], watch) if t[0] is not None]
            _, created = store.add_item(
                source=it.source, url=it.url, title=it.title, body=it.body,
                published_at=it.published_at, published_tz=it.published_tz,
                fetched_at=clock.now(), lang=it.lang, tags=tags, provider_meta=it.provider_meta,
            )
            if created:
                rep.new += 1
            else:
                rep.duplicate += 1
    return rep


class EodhdNewsJob:
    """Daemon loop job: runs `refresh` when `due(store, now)` is True. Never raises."""

    def __init__(self, store, clock, fetcher, token_reader, out=print):
        self.store, self.clock, self._fetcher, self._token, self.out = store, clock, fetcher, token_reader, out

    def _health(self, ok: bool, detail: str) -> None:
        try:
            self.store.record_source_health(HEALTH_SOURCE, ok, detail, self.clock.now())
        except Exception:
            pass

    def tick(self):
        try:
            now = self.clock.now()
            sched = get_schedule(self.store)
            if not sched or not sched["enabled"]:
                return None
            ms = market_clock.load(self.store)
            if not due(self.store, now, ms):
                return None
            mark_ran(self.store, now)   # before running: a crash/failure won't hammer the vendor every poll tick
            rep = refresh(
                self.store, self._fetcher(),
                list_name=sched["list"], limit=sched["limit"],
                token=self._token(), clock=self.clock,
            )
        except (FeedError, ConfigError) as e:
            self.out(f"eodhd refresh failed: {e}")
            self._health(False, str(e))
            return None
        except Exception as e:  # noqa: BLE001
            self.out(f"eodhd refresh failed: {type(e).__name__}")
            self._health(False, type(e).__name__)
            return None
        ok = not rep.errors
        detail = (
            f"{rep.new} new, {rep.duplicate} duplicate, {rep.requests} request(s), "
            f"{rep.symbols} symbol(s), {len(rep.skipped)} skipped"
            + (f"; {len(rep.errors)} error(s): {rep.errors[0][:160]}" if rep.errors else "")
        )
        self._health(ok, detail)
        self.out(f"eodhd refresh: {detail}")
        return rep
