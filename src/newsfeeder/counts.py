"""Daily news COUNTS from EODHD `/api/sentiments` (docs/feeds.md "News counts").

Mechanism only. For each ticker of the user's list `news_intensity` the vendor gives one row per day: how many articles mention it
(`count`) and a vendor model score (`normalized`, stored as `vendor_norm`, never a fact). We store counts append-only in
`news_counts` (a new row only when a day's count or score changed) and expose them read-only (`GET /v1/counts`). Counts measure
mention volume, not relevance: a boilerplate article tagged to dozens of tickers counts for each.

Politics stays with the user: WHICH tickers (the list `news_intensity`), WHEN the daily job runs (`counts schedule set`; there is no
default, nothing runs until it is set) and whether to backfill. The token lives in `<home>/secrets/eodhd.token` (mode 600) and goes
only into the request params (never printed, logged, stored or put into an error text).

A run is all-or-nothing: every batch is fetched and parsed first; a refusal anywhere stores nothing. Nothing here deletes news.
"""
import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from newsfeeder import lists as lists_mod
from newsfeeder import lookup
from newsfeeder.errors import ConfigError, FeedError
from newsfeeder.sources import EODHD_HOST, Request

LIST_NAME = "news_intensity"
SOURCE = "eodhd_sentiments"
HEALTH_SOURCE = "eodhd_counts"
BASE = f"https://{EODHD_HOST}/api/sentiments"
BATCH = 50                       # EODHD API limit we stay under: tickers per request
COLLECT_DAYS = 14                # the scheduled window, so revisions of recent days are caught
MAX_BACKFILL_DAYS = 3650
MIN_TICKERS_FOR_OUTAGE = 2       # "every ticker had 0" says nothing about an outage when only one ticker was asked
SCHEDULE_KEY, LAST_RUN_KEY = "counts.schedule", "counts.last_run_day"
WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
ALLOW_COMMAND = lookup.ALLOW_COMMAND
NOTE = "vendor mention counts, not relevance; vendor_norm is a vendor model score, not a fact"
EXAMPLE_SCHEDULE = "--at 20:30 --tz America/New_York --weekdays mon-fri"      # example, not a recommendation
_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")
_HHMM = re.compile(r"^([01]\d|2[0-3]):[0-5]\d\Z")


def eodhd_codes(symbols) -> dict:
    """{canonical symbol: EODHD code}, sorted by symbol, each once. Indices, futures, exchange suffixes are refused (FeedError)."""
    out = {}
    for s in symbols:
        canon, code = lookup.eodhd_code(s)
        out[canon] = code
    return dict(sorted(out.items()))


def _valid_day(text) -> bool:
    if not isinstance(text, str) or not _DAY.match(text):
        return False
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True


def parse_sentiments(text: str, requested) -> dict:
    """{symbol: [{day, count, vendor_norm}]} from the vendor's answer for the `requested` canonical symbols. Strict: anything
    malformed raises FeedError (nothing is stored by the caller). A requested ticker the vendor left out stays out (not 0); a
    US ticker nobody asked for is ignored; a key that is not a US code is refused."""
    try:
        data = json.loads(text)
    except ValueError as e:
        raise FeedError("eodhd_sentiments: unreadable response; nothing stored") from e
    if not isinstance(data, dict):
        raise FeedError("eodhd_sentiments: unexpected response (not an object keyed by ticker); nothing stored")
    by_code = {code: sym for sym, code in eodhd_codes(requested).items()}
    out = {}
    for key, rows in data.items():
        if not isinstance(key, str) or not key.upper().endswith(".US"):
            raise FeedError("eodhd_sentiments: response holds a non-US or unknown code; nothing stored (indices are not supported)")
        sym = by_code.get(key.upper())
        if sym is None:
            continue
        if not isinstance(rows, list):
            raise FeedError(f"eodhd_sentiments: {sym} is not a list of days; nothing stored")
        seen, parsed = set(), []
        for r in rows:
            if not isinstance(r, dict) or not _valid_day(r.get("date")):
                raise FeedError(f"eodhd_sentiments: {sym} has a row without a valid YYYY-MM-DD date; nothing stored")
            n = r.get("count")
            if isinstance(n, bool) or not isinstance(n, int) or n < 0:
                raise FeedError(f"eodhd_sentiments: {sym} {r['date']} count is not a non-negative whole number; nothing stored")
            norm = r.get("normalized")
            if norm is not None and (isinstance(norm, bool) or not isinstance(norm, (int, float)) or not math.isfinite(norm)):
                raise FeedError(f"eodhd_sentiments: {sym} {r['date']} normalized is not a finite number or null; nothing stored")
            if r["date"] in seen:
                raise FeedError(f"eodhd_sentiments: {sym} has two rows for {r['date']}; nothing stored")
            seen.add(r["date"])
            parsed.append({"day": r["date"], "count": n, "vendor_norm": None if norm is None else float(norm)})
        out[sym] = parsed
    return out


def flag_outages(parsed: dict, requested) -> dict:
    """Copies of the parsed rows with `suspect_outage`: True on a day when EVERY requested ticker is present with count 0 (a vendor
    failure looks like that, quiet news does not). Needs at least MIN_TICKERS_FOR_OUTAGE requested tickers."""
    requested = sorted(set(requested))
    days = {r["day"] for rows in parsed.values() for r in rows}
    bad = set()
    if len(requested) >= MIN_TICKERS_FOR_OUTAGE and all(s in parsed for s in requested):
        for d in days:
            if all(any(r["day"] == d and r["count"] == 0 for r in parsed[s]) for s in requested):
                bad.add(d)
    return {s: [dict(r, suspect_outage=r["day"] in bad) for r in rows] for s, rows in parsed.items()}


@dataclass
class CountsReport:
    requests: int = 0
    symbols: int = 0
    new: int = 0
    unchanged: int = 0
    missing: list = field(default_factory=list)
    skipped: list = field(default_factory=list)
    outage_rows: int = 0
    window: tuple = ("", "")


def _failure(e: FeedError, token: str) -> FeedError:
    text = str(e)
    if text.startswith("domain not allowed"):
        return FeedError(f"domain not allowed: {EODHD_HOST}; allow it first with: {ALLOW_COMMAND}")
    return lookup._fail_text(e, token)


def run_counts(store, fetcher, symbols, *, days, retro, token, clock=None) -> CountsReport:
    """Fetch the last `days` days for `symbols` (batches of BATCH), store new versions. All-or-nothing; raises FeedError."""
    clock = clock or store.clock
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= MAX_BACKFILL_DAYS:
        raise FeedError(f"days must be a whole number from 1 to {MAX_BACKFILL_DAYS}")
    codes = eodhd_codes(symbols)
    if not codes:
        raise FeedError("give at least one symbol")
    now = clock.now()
    today = now.astimezone(timezone.utc).date()
    start, end = (today - timedelta(days=days)).isoformat(), today.isoformat()
    names = list(codes)
    parsed, rep = {}, CountsReport(symbols=len(names), window=(start, end))
    for i in range(0, len(names), BATCH):
        batch = names[i:i + BATCH]
        req = Request(BASE, {"s": ",".join(codes[s] for s in batch), "from": start, "to": end, "fmt": "json", "api_token": token})
        rep.requests += 1
        try:
            resp = fetcher.fetch(req)
            parsed.update(parse_sentiments(resp.text, batch))
        except FeedError as e:
            raise _failure(e, token) from None
    rep.missing = [s for s in names if s not in parsed]
    flagged = flag_outages(parsed, names)
    rows = [dict(r, symbol=s) for s in sorted(flagged) for r in flagged[s]]
    rep.outage_rows = sum(1 for r in rows if r["suspect_outage"])
    rep.new, rep.unchanged = store.add_count_versions(rows, source=SOURCE, ingest_time=now, retro=retro)
    return rep


def list_symbols(store) -> tuple[list, list]:
    """(supported symbols, skipped members) of the active members of the list `news_intensity`; a member the EODHD US endpoint
    cannot serve (an index, a future) is skipped, not fatal."""
    try:
        members = lists_mod.list_symbols(store, LIST_NAME) if lists_mod.get_list(store, LIST_NAME) else []
    except Exception:
        members = []
    ok, skipped = [], []
    for s in members:
        try:
            ok.append(lookup.eodhd_code(s)[0])
        except FeedError:
            skipped.append(s)
    return sorted(set(ok)), skipped


def empty_list_error() -> FeedError:
    return FeedError(f"the list '{LIST_NAME}' does not exist or has no usable member: create it with `newsfeeder lists create {LIST_NAME}` "
                     f"and add symbols with `newsfeeder lists add {LIST_NAME} SYMBOL...`")


def collect(store, fetcher, *, token, clock=None, days=COLLECT_DAYS, retro=False) -> CountsReport:
    """One run over the active members of `news_intensity` (what the schedule calls)."""
    syms, skipped = list_symbols(store)
    if not syms:
        raise empty_list_error()
    rep = run_counts(store, fetcher, syms, days=days, retro=retro, token=token, clock=clock)
    rep.skipped = skipped
    return rep


# ---- schedule: user state in the database settings, no default ---------------------------------------------------------
def _weekdays(text) -> list:
    if not isinstance(text, str) or not text.strip():
        raise FeedError("weekdays: give names such as mon-fri or mon,wed,fri")
    chosen = set()
    for part in text.strip().lower().split(","):
        a, sep, b = part.strip().partition("-")
        if a not in WEEKDAYS or (sep and b not in WEEKDAYS):
            raise FeedError(f"weekdays: {part!r} is not one of {', '.join(WEEKDAYS)} (or a range such as mon-fri)")
        i = WEEKDAYS.index(a)
        j = WEEKDAYS.index(b) if sep else i
        while True:
            chosen.add(WEEKDAYS[i])
            if i == j:
                break
            i = (i + 1) % 7
    return [d for d in WEEKDAYS if d in chosen]


def make_schedule(at, tz, weekdays) -> dict:
    """The validated schedule dict {at: 'HH:MM', tz, weekdays: [..]}; FeedError says what is wrong. Nothing is stored."""
    if not isinstance(at, str) or not _HHMM.match(at):
        raise FeedError("--at must be HH:MM, 24 hours (for example 20:30)")
    if not isinstance(tz, str) or not tz.strip():
        raise FeedError("--tz must be an IANA zone such as America/New_York")
    try:
        ZoneInfo(tz)
    except (KeyError, ValueError, OSError):
        raise FeedError(f"--tz {tz!r} is not a known IANA time zone") from None
    return {"at": at, "tz": tz, "weekdays": _weekdays(weekdays)}


def get_schedule(store) -> dict | None:
    v = store.get_setting(SCHEDULE_KEY)
    if not isinstance(v, dict):
        return None
    try:
        return make_schedule(v.get("at"), v.get("tz"), ",".join(v.get("weekdays") or []))
    except FeedError:
        return None                      # a corrupt stored schedule never runs


def set_schedule(store, schedule: dict, *, actor: str) -> bool:
    return store.set_setting(SCHEDULE_KEY, schedule, actor=actor, reason="counts schedule set")


def clear_schedule(store, *, actor: str) -> bool:
    return store.set_setting(SCHEDULE_KEY, None, actor=actor, reason="counts schedule clear")


def _local(schedule, now):
    return now.astimezone(ZoneInfo(schedule["tz"])) if schedule else now.astimezone(timezone.utc)


def due(store, now: datetime) -> bool:
    """True when a schedule is set and now (in its zone) is on one of its weekdays, at or after its time, and the job has not
    already run for this local day. A daemon that was down at the time catches up the same day; one that already ran does not rerun."""
    s = get_schedule(store)
    if s is None:
        return False
    local = _local(s, now)
    if WEEKDAYS[local.weekday()] not in s["weekdays"] or local.strftime("%H:%M") < s["at"]:
        return False
    return store.get_setting(LAST_RUN_KEY) != local.date().isoformat()


def mark_ran(store, now: datetime) -> None:
    day = _local(get_schedule(store), now).date().isoformat()
    store.set_setting(LAST_RUN_KEY, day, actor="daemon:counts", reason="counts job ran")


class CountsJob:
    """What the daemon calls on every tick: runs `collect` when the schedule is due. It NEVER raises: a failure is logged through
    `out` and recorded in source_health (source `eodhd_counts`), and the day is not retried (the 14-day window of the next run
    recovers it), so a failing job cannot hammer the vendor or stop the news crawl."""

    def __init__(self, store, clock, fetcher, token_reader, out=print):
        self.store, self.clock, self._fetcher, self._token, self.out = store, clock, fetcher, token_reader, out

    def _health(self, ok, detail):
        try:
            self.store.record_source_health(HEALTH_SOURCE, ok, detail, self.clock.now())
        except Exception:        # health reporting must not break the job
            pass

    def tick(self):
        try:
            now = self.clock.now()
            if not due(self.store, now):
                return None
            mark_ran(self.store, now)             # before the run: a crash or a failure never causes a second run today
            rep = collect(self.store, self._fetcher(), token=self._token(), clock=self.clock)
        except (FeedError, ConfigError) as e:
            self.out(f"counts job failed: {e}")
            self._health(False, str(e))
            return None
        except Exception as e:                    # noqa: BLE001 - isolation: only the type name, never a message that could carry a secret
            self.out(f"counts job failed: {type(e).__name__}")
            self._health(False, type(e).__name__)
            return None
        self._health(True, f"{rep.new} new, {rep.unchanged} unchanged, {rep.requests} request(s), {rep.symbols} symbol(s)")
        self.out(f"counts job: {rep.new} new, {rep.unchanged} unchanged, {rep.requests} request(s)")
        return rep
