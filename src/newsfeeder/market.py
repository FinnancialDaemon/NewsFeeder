"""The market clock: a pure function from "now" to the crawl phase (`standard` or `offhours`) and the next change.

Mechanism only. Every value comes from `MarketSettings`, which the user stores in `news.db` (keys `market.*`, the same names
and the same holiday JSON shape as the DataFeeder); the shipped values (`DEFAULTS`, `EXAMPLE_HOLIDAYS`) are labelled "example,
not a recommendation". Times are wall-clock in an IANA zone (DST-aware via zoneinfo), never fixed offsets.

The standard window is, on each weekday that is not a full holiday, from `open - lead` until `close` (or the early-close
time of that day). News is never paused: outside the window the crawler only slows down (see `crawler.py`), so there is no
`afterhours_end` here. Values stored under the old keys (`market_tz`, ...) are still read when the new key is absent.
"""
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from newsfeeder.errors import MAX_INTERVAL_S

EXAMPLE_LABEL = "example, not a recommendation"
TZ_KEY, OPEN_KEY, CLOSE_KEY = "market.tz", "market.open", "market.close"
LEAD_KEY, OFFHOURS_KEY, HOLIDAYS_KEY = "market.lead_minutes", "market.offhours_interval_s", "market.holidays"
DEFAULTS = {TZ_KEY: "America/New_York", OPEN_KEY: "09:30", CLOSE_KEY: "16:00", LEAD_KEY: 60, OFFHOURS_KEY: 3600}
SIMPLE_KEYS = (TZ_KEY, OPEN_KEY, CLOSE_KEY, LEAD_KEY, OFFHOURS_KEY)
LEGACY_KEYS = {TZ_KEY: "market_tz", OPEN_KEY: "market_open", CLOSE_KEY: "market_close", LEAD_KEY: "market_lead_min",
               OFFHOURS_KEY: "market_offhours_interval_s", HOLIDAYS_KEY: "market_holidays"}
STANDARD, OFFHOURS = "standard", "offhours"
MIN_OFFHOURS_INTERVAL_S = 1
HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)\Z")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")


class MarketError(ValueError):
    pass


@dataclass(frozen=True)
class Holiday:
    day: str                     # YYYY-MM-DD, local date at the market's zone
    kind: str                    # "closed" or "early"
    close: str | None = None     # HH:MM for an early close
    name: str = ""

    def as_dict(self) -> dict:
        return {"day": self.day, "kind": self.kind, "close": self.close, "name": self.name}


# NYSE 2026-2027 (same list as the DataFeeder). Example, not a recommendation: check against the exchange calendar.
EXAMPLE_HOLIDAYS = tuple(
    Holiday(d, "closed", None, n) for d, n in (
        ("2026-01-01", "New Year's Day"), ("2026-01-19", "Martin Luther King Jr. Day"), ("2026-02-16", "Washington's Birthday"),
        ("2026-04-03", "Good Friday"), ("2026-05-25", "Memorial Day"), ("2026-06-19", "Juneteenth"),
        ("2026-07-03", "Independence Day (observed)"), ("2026-09-07", "Labor Day"), ("2026-11-26", "Thanksgiving Day"),
        ("2026-12-25", "Christmas Day"),
        ("2027-01-01", "New Year's Day"), ("2027-01-18", "Martin Luther King Jr. Day"), ("2027-02-15", "Washington's Birthday"),
        ("2027-03-26", "Good Friday"), ("2027-05-31", "Memorial Day"), ("2027-06-18", "Juneteenth (observed)"),
        ("2027-07-05", "Independence Day (observed)"), ("2027-09-06", "Labor Day"), ("2027-11-25", "Thanksgiving Day"),
        ("2027-12-24", "Christmas Day (observed)"))
) + tuple(
    Holiday(d, "early", "13:00", n) for d, n in (
        ("2026-11-27", "Day after Thanksgiving"), ("2026-12-24", "Christmas Eve"), ("2027-11-26", "Day after Thanksgiving"))
)


def _hhmm(text, what) -> time:
    if not isinstance(text, str) or not HHMM_RE.match(text):
        raise MarketError(f"{what} must be a time as HH:MM (24 hours)")
    return time.fromisoformat(text)


def check_tz(name) -> str:
    try:
        ZoneInfo(str(name))
    except (ZoneInfoNotFoundError, ValueError, OSError):
        raise MarketError(f"unknown time zone {name!r} (an IANA name such as America/New_York)") from None
    return str(name)


@dataclass(frozen=True)
class MarketSettings:
    tz: str = DEFAULTS[TZ_KEY]
    open: str = DEFAULTS[OPEN_KEY]
    close: str = DEFAULTS[CLOSE_KEY]
    lead_minutes: int = DEFAULTS[LEAD_KEY]
    offhours_interval_s: float = DEFAULTS[OFFHOURS_KEY]
    holidays: tuple = ()          # tuple of Holiday


def validate_holiday(h: Holiday) -> Holiday:
    if not isinstance(h.day, str) or not DATE_RE.match(h.day):
        raise MarketError("a holiday date must be YYYY-MM-DD")
    try:
        d = date.fromisoformat(h.day)
    except ValueError:
        raise MarketError(f"{h.day!r} is not a calendar date") from None
    if h.kind not in ("closed", "early"):
        raise MarketError("a holiday kind is 'closed' or 'early'")
    if h.kind == "early":
        _hhmm(h.close, "early close")
    elif h.close is not None:
        raise MarketError("a full holiday has no close time")
    return Holiday(d.isoformat(), h.kind, h.close, " ".join(str(h.name or "").split())[:60])


def validate(s: MarketSettings) -> MarketSettings:
    check_tz(s.tz)
    o, c = _hhmm(s.open, "open"), _hhmm(s.close, "close")
    if not o < c:
        raise MarketError("open must be earlier than close")
    if isinstance(s.lead_minutes, bool) or not isinstance(s.lead_minutes, int) or not 0 <= s.lead_minutes <= o.hour * 60 + o.minute:
        raise MarketError("lead minutes must be a whole number from 0 up to the minutes since midnight at the open (the lead stays on the same day)")
    if isinstance(s.offhours_interval_s, bool) or not isinstance(s.offhours_interval_s, (int, float)) \
            or not MIN_OFFHOURS_INTERVAL_S <= s.offhours_interval_s <= MAX_INTERVAL_S:    # also rejects nan and inf
        raise MarketError("off-hours interval must be a finite number of seconds from 1 to one year")
    for h in s.holidays:
        validate_holiday(h)
        if h.kind == "early" and not (o < _hhmm(h.close, "early close") <= c):
            raise MarketError("early close must be after open and not after close")
    return s


def _window(s: MarketSettings, day: date):
    """(start, end) aware datetimes of the standard window of that local date, or None (weekend or full holiday)."""
    if day.weekday() >= 5:
        return None
    z = ZoneInfo(s.tz)
    close = time.fromisoformat(s.close)
    for h in s.holidays:
        if h.day == day.isoformat():
            if h.kind == "closed":
                return None
            close = time.fromisoformat(h.close)
    start = datetime.combine(day, time.fromisoformat(s.open), z) - timedelta(minutes=s.lead_minutes)
    return start, datetime.combine(day, close, z)


def phase(now: datetime, s: MarketSettings):
    """(phase, next_change_utc): `standard` or `offhours` at `now`, and the UTC time the phase next changes."""
    if now.tzinfo is None:
        raise MarketError("phase needs a timezone-aware time")
    z = ZoneInfo(s.tz)
    local = now.astimezone(z)
    for i in range(-1, 15):
        w = _window(s, local.date() + timedelta(days=i))
        if w is None:
            continue
        start, end = w
        if start <= now < end:
            return STANDARD, end.astimezone(timezone.utc)
        if now < start:
            return OFFHOURS, start.astimezone(timezone.utc)
    return OFFHOURS, now.astimezone(timezone.utc) + timedelta(days=15)    # no window within 15 days (calendar all closed)


def effective_interval(source_interval_s: float, current_phase: str, s: MarketSettings) -> float:
    """The source's own interval in the standard window; off hours the slower of its own and the off-hours interval."""
    if current_phase == STANDARD:
        return float(source_interval_s)
    return max(float(source_interval_s), float(s.offhours_interval_s))


# ---- the user's stored choices (news.db settings, new keys first, old keys as a fallback) -------------------------
def _get(store, key):
    v = store.get_setting(key, None)
    if v is None:
        v = store.get_setting(LEGACY_KEYS[key], None)
    return v


def sources(store) -> dict:
    return {k: ("stored" if _get(store, k) is not None else "example seed") for k in SIMPLE_KEYS}


def _legacy_holiday(r) -> Holiday:
    """Accepts the DataFeeder shape (day, kind, close, name) and the old NewsFeeder shape (date, kind, close, note)."""
    return validate_holiday(Holiday(r.get("day", r.get("date")), r.get("kind"), r.get("close"), r.get("name", r.get("note", ""))))


def stored_holidays(store) -> list:
    """The stored list, or the labelled example list until the user stores one. Bad rows are skipped, never fatal."""
    raw = _get(store, HOLIDAYS_KEY)
    if not isinstance(raw, list):
        return list(EXAMPLE_HOLIDAYS)
    out = []
    for r in raw:
        try:
            out.append(_legacy_holiday(r))
        except (MarketError, AttributeError):
            continue
    return sorted(out, key=lambda h: h.day)


def holidays_stored(store) -> bool:
    return isinstance(_get(store, HOLIDAYS_KEY), list)


def load(store) -> MarketSettings:
    """The user's stored values over the labelled example defaults; holidays: the example list until the user changes it."""
    def g(k):                # one stored-value lookup per key (the old-key fallback inside _get is the only second read)
        v = _get(store, k)
        return DEFAULTS[k] if v is None else v
    return MarketSettings(str(g(TZ_KEY)), str(g(OPEN_KEY)), str(g(CLOSE_KEY)), int(g(LEAD_KEY)), float(g(OFFHOURS_KEY)),
                          tuple(stored_holidays(store)))


def set_clock(store, changes: dict, *, actor, reason) -> MarketSettings:
    """Validate the settings with `changes` applied (nothing stored when invalid), then store only the keys given."""
    changes = {k: v for k, v in changes.items() if v is not None}
    keys = {"tz": TZ_KEY, "open": OPEN_KEY, "close": CLOSE_KEY, "lead_minutes": LEAD_KEY, "offhours_interval_s": OFFHOURS_KEY}
    unknown = set(changes) - set(keys)
    if unknown:
        raise MarketError(f"unknown market setting(s): {', '.join(sorted(unknown))}")
    cur = load(store)
    merged = validate(MarketSettings(**{**cur.__dict__, **changes}))
    for k in changes:
        store.set_setting(keys[k], getattr(merged, k), actor=actor, reason=reason)
    return load(store)


def _save_holidays(store, items, actor, reason) -> None:
    store.set_setting(HOLIDAYS_KEY, [h.as_dict() for h in sorted(items, key=lambda h: h.day)], actor=actor, reason=reason)


def add_holiday(store, day, kind, close=None, name="", *, actor, reason) -> Holiday:
    """Add or replace the entry for a date. The first change copies the example list into the stored one."""
    h = validate_holiday(Holiday(day, kind, close, name))
    validate(MarketSettings(**{**load(store).__dict__, "holidays": (h,)}))        # early close must fit the session
    items = {x.day: x for x in stored_holidays(store)}
    items[h.day] = h
    _save_holidays(store, items.values(), actor, reason)
    return h


def remove_holiday(store, day, *, actor, reason) -> None:
    items = {x.day: x for x in stored_holidays(store)}
    if day not in items:
        raise MarketError(f"no holiday or early close on {day}; see: market holidays list")
    del items[day]
    _save_holidays(store, items.values(), actor, reason)


def reset_holidays(store, *, actor, reason) -> None:
    """Forget the stored list: the labelled example list applies again."""
    store.set_setting(HOLIDAYS_KEY, None, actor=actor, reason=reason)
    if store.get_setting(LEGACY_KEYS[HOLIDAYS_KEY], None) is not None:        # an old-key list must not come back
        store.set_setting(LEGACY_KEYS[HOLIDAYS_KEY], None, actor=actor, reason=reason)
