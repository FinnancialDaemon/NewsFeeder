"""News crawler: a scheduler loop that runs due sources, stores new items and records per-source health.

Mechanism only. `sources` and `watchlist` are callables (or plain values) read on every tick, so the user's choices in
`news.db` (enabled sources, intervals, watchlist) take effect without a restart and no policy is held here.
One failing source (or one failing request inside a source) never stops the others. Dedupe is the store's job
(`add_item` returns created=False for a duplicate). Conditional GET validators and backoff state are in memory only.
"""
import random
import threading
from dataclasses import dataclass, field
from datetime import timedelta

from newsfeeder import market as market_clock
from newsfeeder.errors import ConfigError, FeedError, check_interval
from newsfeeder.sources import RawItem, Response, make_adapter
from newsfeeder.tagging import tag_item

BACKOFF_CAP_S = 86400.0      # mechanism limit on retry spacing, not a user preference
JITTER_FRACTION = 0.1


@dataclass
class SourceConfig:
    name: str
    adapter: str
    params: dict = field(default_factory=dict)
    interval_s: float = 3600.0
    enabled: bool = False       # nothing is enabled until the user says so

    @classmethod
    def from_dict(cls, d: dict) -> "SourceConfig":
        return cls(d["name"], d["adapter"], dict(d.get("params") or {}), check_interval(d.get("interval_s", 3600), "interval_s"),
                   bool(d.get("enabled", False)))


@dataclass
class SourceReport:
    source: str
    new: int = 0
    duplicate: int = 0
    not_modified: int = 0
    errors: list[str] = field(default_factory=list)
    requests: int = 0

    @property
    def ok(self) -> bool:
        return not self.errors


class Crawler:
    def __init__(self, store, fetcher, clock, sources, watchlist=None, *, rng=random.random, market=None):
        """`market`: None (every source keeps its own interval) or a callable/value giving `market.MarketSettings`; then
        outside the standard window no source runs faster than the off-hours interval (news is slowed, never paused)."""
        self.store, self.fetcher, self.clock = store, fetcher, clock
        self._sources, self._watchlist, self._rng, self._market = sources, watchlist, rng, market
        self._last: dict[str, tuple] = {}        # source -> (last run datetime, jitter factor); due time is derived on each tick
        self._failures: dict[str, int] = {}
        self._validators: dict[tuple, dict] = {}  # (source, url, params) -> {etag, last_modified}

    def _configs(self) -> list[SourceConfig]:
        raw = self._sources() if callable(self._sources) else self._sources
        out = []
        for c in raw:
            try:
                out.append(c if isinstance(c, SourceConfig) else SourceConfig.from_dict(c))
            except (ConfigError, KeyError, TypeError, ValueError):
                continue               # a corrupt stored source is skipped, never fatal to the others
        return out

    def _watch(self) -> dict:
        w = self._watchlist() if callable(self._watchlist) else self._watchlist
        return dict(w or {})

    MARKET_CACHE_S = 5.0     # labelled bound: market settings are re-read at most this often (a CLI change shows within it)

    def _market_settings(self):
        if not callable(self._market):
            return self._market
        now = self.clock.now()
        c = getattr(self, "_market_cache", None)
        if c is not None and 0 <= (now - c[0]).total_seconds() < self.MARKET_CACHE_S:
            return c[1]
        m = self._market()
        self._market_cache = (now, m)
        return m

    def interval_for(self, cfg: SourceConfig, now=None) -> float:
        """The interval in force now: the source's own in the standard window, else the slower of it and the off-hours one."""
        m = self._market_settings()
        if m is None:
            return cfg.interval_s
        now = now or self.clock.now()
        return market_clock.effective_interval(cfg.interval_s, market_clock.phase(now, m)[0], m)

    def next_due(self, cfg: SourceConfig):
        """Last run + the interval in force NOW (so a phase change takes effect at once, not after the old long wait)."""
        last = self._last.get(cfg.name)
        if last is None:
            return None
        at, jitter = last
        n = self._failures.get(cfg.name, 0)
        delay = min(self.interval_for(cfg) * 2 ** n, BACKOFF_CAP_S) if n else self.interval_for(cfg)
        return at + timedelta(seconds=delay * (1 + JITTER_FRACTION * jitter))

    def due(self) -> list[SourceConfig]:
        now = self.clock.now()
        out = []
        for c in self._configs():
            try:                       # one bad source (corrupt interval, overflow) must not starve the others
                if c.enabled and (self.next_due(c) or now) <= now:
                    out.append(c)
            except (ArithmeticError, ValueError, TypeError, ConfigError):
                continue
        return out

    def tick(self) -> dict[str, SourceReport]:
        """Run every enabled source that is due once. Returns a report per source that ran."""
        watch = self._watch()
        out = {}
        for cfg in self.due():
            out[cfg.name] = self.run_source(cfg, watch)
        return out

    def crawl_once(self) -> dict[str, SourceReport]:
        """Run every enabled source now, ignoring the schedule (the CLI's `crawl once`)."""
        watch = self._watch()
        return {c.name: self.run_source(c, watch) for c in self._configs() if c.enabled}

    def run_source(self, cfg: SourceConfig, watch: dict) -> SourceReport:
        rep = SourceReport(cfg.name)
        now = self.clock.now()
        try:
            adapter = make_adapter(cfg.adapter, **({"now": self.clock.now} if cfg.adapter == "finnhub" else {}))
            reqs = adapter.requests(cfg.params, sorted(watch))
        except FeedError as e:
            rep.errors.append(str(e))
            reqs = []
        for req in reqs:
            rep.requests += 1
            key = (cfg.name, req.url, tuple(sorted(req.params.items())))
            try:
                resp = self.fetcher.fetch(req, self._validators.get(key))
                if resp.status == 304:
                    rep.not_modified += 1
                    continue
                items = adapter.parse(req, resp.text, cfg.name)
            except Exception as e:    # any failure of one request is isolated, whatever its type
                rep.errors.append(f"{req.symbol or req.url}: {e}")
                continue
            store_errors = 0
            for it in items:
                try:
                    self._store(it, watch, rep)
                except Exception as e:
                    store_errors += 1
                    rep.errors.append(f"store {it.url}: {e}")
            if store_errors:
                self._validators.pop(key, None)    # remember validators only after parse AND store succeeded: else a 304 loses items
            else:
                self._remember(key, resp)
        self._finish(cfg, rep, now)
        return rep

    def _remember(self, key, resp: Response) -> None:
        h = {k.lower(): v for k, v in resp.headers.items()}
        v = {k: h[k.replace("_", "-")] for k in ("etag", "last_modified") if h.get(k.replace("_", "-"))}
        if v:
            self._validators[key] = v
        else:
            self._validators.pop(key, None)

    def _store(self, it: RawItem, watch: dict, rep: SourceReport) -> None:
        # item, tags and (when a sink is set) its outbox facts are one transaction: no item without tags or facts
        item_id, created = self.store.add_item(source=it.source, url=it.url, title=it.title, body=it.body, published_at=it.published_at,
                                               published_tz=it.published_tz, fetched_at=self.clock.now(), lang=it.lang,
                                               tags=tag_item(it.title, it.body, it.tickers, watch), filing=it.filing)
        if not created:
            rep.duplicate += 1
            return
        rep.new += 1

    def _finish(self, cfg: SourceConfig, rep: SourceReport, now) -> None:
        succeeded = rep.new + rep.duplicate + rep.not_modified > 0 or (rep.requests > 0 and not rep.errors)
        failed = bool(rep.errors) and not succeeded    # partial failures keep the normal schedule
        if failed:
            self._failures[cfg.name] = self._failures.get(cfg.name, 0) + 1
        else:
            self._failures[cfg.name] = 0
        self._last[cfg.name] = (now, self._rng())
        detail = (f"{rep.new} new, {rep.duplicate} duplicate, {rep.not_modified} not modified"
                  + (f"; {len(rep.errors)} errors: {rep.errors[0][:200]}" if rep.errors else ""))
        try:
            self.store.record_source_health(cfg.name, rep.ok, detail, now)
        except Exception:    # health reporting must not stop the crawl
            pass

    def run_forever(self, stop: threading.Event, poll_s: float = 1.0) -> None:
        while not stop.is_set():
            self.tick()
            stop.wait(poll_s)
