"""The generic event sink: facts out, to one local URL, through a local outbox. Default OFF, set only at the CLI.

NewsFeeder knows nothing about any receiver by name. Two settings, both changed only by `newsfeeder sink set|off`
(`sink.url`, `sink.token_file`): a URL (plain http, loopback only) and a token file (mode 600; its content is read at send
time and never stored, printed, logged or put in an error). Facts are written to the `outbox` table in the same transaction as
the item or health row they describe (store.py), so a fact is never lost or invented; `Drainer` posts them in batches of at
most 100 from a thread of the daemon, with an idempotent `ref`, and retries with backoff. A drain failure cannot slow or stop
the crawler: it runs in its own thread, does its HTTP outside the store lock, and never raises.

The receiver contract: `POST <url>/events` with `{"events": [fact, ...]}` (at most 100) and `Authorization: Bearer <token>`;
200 when the facts are stored or already known; `GET <url>/health` is public. A fact is
`{"kind", "subject", "ref", "event_time", "payload"}`. Kinds and keys used here (the receiver's registry must declare the same):
`news_item` (item_id, source, url, time_estimated), `filing` (accession, form, url), `source_stale` (provider, last_ok).
Payloads carry ids, times, URLs and symbols only: never a title, a body or any outside text. Tickers are hints from rules,
not facts; an item with several tickers publishes one fact per ticker, an item with none one fact with an empty subject.

Outbox bounds: at most OUTBOX_CAP rows. Beyond the cap the NEWEST facts are dropped (not queued) and counted in `dropped`
(shown by `sink status`); nothing older is lost and nothing is dropped silently. A fact the receiver refuses (400, 413,
422) is found by bisecting the batch, deleted and counted in `rejected`; after MAX_CONSECUTIVE_REFUSALS refusals in a row
with no success in between the drainer parks (last_error `parked_refusals`): it keeps the rows and retries with backoff.
Network errors, 401, 403, 429 and 5xx keep the rows.
"""
import ipaddress
import json
import random
import re
import stat
import threading
import urllib.error
import urllib.request
from datetime import timezone
from pathlib import Path
from urllib.parse import urlsplit

from newsfeeder.errors import ConfigError

URL_KEY, TOKEN_FILE_KEY = "sink.url", "sink.token_file"     # the only two settings (default: unset = off)
SOURCE = "newsfeeder"            # informational: the receiver binds the source to the token, never to the body
OUTBOX_CAP = 10_000
BATCH = 100                      # the receiver's batch maximum
MAX_STR = 512                    # the receiver's cap for every payload string and ref
TIMEOUT_S = 5
BACKOFF_START_S, BACKOFF_CAP_S = 1.0, 300.0
IDLE_POLL_S = 1.0
URL_MAX, TOKEN_MAX = 200, 512
REFUSED = (400, 413, 422)        # the receiver judged the fact itself bad: dropped and counted, never retried forever
# 403 is NOT here: it is an authorization problem (wrong token or source binding), not a bad fact, so it keeps the rows and backs off.
MAX_CONSECUTIVE_REFUSALS = 20    # mechanism bound: after this many refusals in a row without one success the drainer parks
                                 # (keeps every remaining row, retries with backoff) instead of draining the whole outbox

_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
_PATH = re.compile(r"^(/(?!\.+(/|\Z))[A-Za-z0-9._~-]{1,40}){0,4}\Z")
_TOKEN = re.compile(r"^[\x21-\x7e]{8,512}\Z")
_SUBJECT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=^/:-]{0,63}\Z")
_ACCESSION = re.compile(r"(?<![0-9])[0-9]{10}-[0-9]{2}-[0-9]{6}(?![0-9])")
FORM_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9/.\-]{0,19}\Z")


# ---- settings: validate before anything is stored ---------------------------------------------------------------
def _loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def check_url(url) -> str:
    """The canonical base URL, or ConfigError. Plain http, a loopback host (127.0.0.0/8, ::1 or `localhost`), an explicit port,
    an optional short path (the API base, e.g. /v1); no user info, query or fragment."""
    if not isinstance(url, str) or not url or len(url) > URL_MAX or _CONTROL.search(url) or not url.isascii() \
            or url != url.strip() or " " in url:
        raise ConfigError("the sink URL must be one short ASCII line like http://127.0.0.1:8704/v1")
    try:
        parts = urlsplit(url)
        port = parts.port
        host = parts.hostname or ""
    except ValueError:
        raise ConfigError("the sink URL is not a valid URL") from None
    if parts.scheme != "http":
        raise ConfigError("the sink URL must use plain http on loopback (no https, no other scheme)")
    if "@" in parts.netloc or parts.query or parts.fragment or "?" in url or "#" in url:
        raise ConfigError("the sink URL must not carry user info, a query or a fragment")
    if not host or not _loopback(host):
        raise ConfigError("the sink URL host must be loopback (127.0.0.1, ::1 or localhost): the sink never leaves this machine")
    if port is None or not 1 <= port <= 65535:
        raise ConfigError("the sink URL needs an explicit port, for example http://127.0.0.1:8704/v1")
    path = parts.path.rstrip("/")
    if not _PATH.match(path):
        raise ConfigError("the sink URL path must be short and plain (for example /v1)")
    host_text = f"[{host}]" if ":" in host else host
    return f"http://{host_text}:{port}{path}"


def read_token(path) -> str:
    """The token in `path` (mode 600, a regular file, one printable token). Errors never contain the content."""
    if not isinstance(path, str) or not path or "\x00" in path:
        raise ConfigError("no token file is set")
    p = Path(path).expanduser()
    try:
        st = p.stat()
        if not stat.S_ISREG(st.st_mode):
            raise ConfigError("the token file is not a regular file")
        if st.st_mode & 0o077:
            raise ConfigError("the token file must be readable by its owner only (mode 600)")
        text = p.read_text(encoding="ascii")[:TOKEN_MAX + 8].strip()
    except OSError:
        raise ConfigError("cannot read the token file") from None
    except UnicodeDecodeError:
        raise ConfigError("the token file does not hold a token") from None
    if not _TOKEN.match(text):
        raise ConfigError("the token file must hold one token (printable characters, no spaces, 8 to 512 long)")
    return text


def token_file_state(path) -> str:
    """For status output: a word about the file, never its content."""
    try:
        read_token(path)
        return "ok (mode 600)"
    except ConfigError as e:
        return str(e)


# ---- facts: ids, times, URLs and symbols only ---------------------------------------------------------------------
def _ts(dt) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def safe_string(value) -> str:
    """A payload string the receiver will accept: control characters removed, capped at 512."""
    return _CONTROL.sub("", str(value or ""))[:MAX_STR]


def safe_url(url) -> str:
    """The URL when it fits (http(s), at most 512 characters, no control characters), else '' (the item id still names it)."""
    u = str(url or "")
    return u if u.startswith(("http://", "https://")) and len(u) <= MAX_STR and not _CONTROL.search(u) else ""


def subjects_of(tags) -> list:
    """One subject per distinct tagged ticker (sorted); [''] (market-wide) when the item has none. Tickers are hints."""
    tickers = sorted({t.upper() for t, *_ in (tags or []) if t and _SUBJECT.match(t.upper())})
    return tickers or [""]


def filing_meta(url, form) -> dict | None:
    """{accession, form} from structured fields only (the accession in the filing URL, the form from the feed's category
    term), or None when either is missing or malformed: a filing fact is never guessed."""
    m = _ACCESSION.search(str(url or ""))
    f = str(form or "").strip()
    # "filing" is the parser's placeholder when the feed gave no form
    return {"accession": m.group(0), "form": f} if m and FORM_RE.match(f) and f != "filing" else None


def item_facts(item_id, source, url, event_time, time_estimated, tags, filing=None) -> list:
    """Facts for a new item: a `filing` fact per subject when `filing` ({accession, form}) is given, else a `news_item` fact
    per subject. `ref` is the item id (or the accession), so the receiver dedupes a re-send."""
    out = []
    for subject in subjects_of(tags):
        if filing:
            kind, ref = "filing", filing["accession"]
            payload = {"accession": filing["accession"], "form": filing["form"], "url": safe_url(url)}
        else:
            kind, ref = "news_item", str(item_id)
            payload = {"item_id": str(item_id), "source": safe_string(source), "url": safe_url(url),
                       "time_estimated": bool(time_estimated)}
        out.append({"kind": kind, "subject": subject, "ref": ref, "event_time": _ts(event_time), "payload": payload})
    return out


def stale_fact(provider, last_ok, now) -> dict:
    """One fact per outage (when the source goes from working, or never seen, to failing): `ref` carries the last good time,
    which does not change while the source keeps failing. The subject is the provider name (as DataFeeder does)."""
    last_ok = safe_string(last_ok)
    subject = safe_string(provider)
    return {"kind": "source_stale", "subject": subject if _SUBJECT.match(subject) else "",
            "ref": safe_string(f"{provider}@{last_ok or 'never'}"), "event_time": _ts(now),
            "payload": {"provider": subject, "last_ok": last_ok}}


# ---- sending ---------------------------------------------------------------------------------------------------
class SinkError(Exception):
    """A send problem. `code` is a short fixed word; never the exception text."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def default_opener():
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect)


def request(url, path, token=None, body=None, *, opener=None, timeout=TIMEOUT_S):
    """One call to `<url><path>`: returns (status, parsed JSON object or {}). Raises SinkError with a fixed code. The URL is
    validated again here, so a tampered setting cannot send the token anywhere else."""
    base = check_url(url)
    req = urllib.request.Request(base + path, method="POST" if body is not None else "GET")
    req.add_header("Accept", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    data = None
    if body is not None:
        data = json.dumps(body, separators=(",", ":")).encode()
        req.add_header("Content-Type", "application/json")
    try:
        with (opener or default_opener()).open(req, data, timeout=timeout) as resp:
            status, raw = resp.status, resp.read(65536)
    except urllib.error.HTTPError as e:
        status = e.code
        try:
            raw = e.read(65536)
        except OSError:
            raw = b""
    except TimeoutError:
        raise SinkError("timeout") from None
    except (urllib.error.URLError, OSError, ValueError):
        raise SinkError("unreachable") from None
    try:
        parsed = json.loads(raw) if raw else {}
    except ValueError:
        parsed = {}
    return status, parsed if isinstance(parsed, dict) else {}


def post_batch(cfg, token, rows, *, opener=None, timeout=TIMEOUT_S) -> int:
    """POST the facts of `rows` ([(id, fact dict)]); returns the HTTP status."""
    status, _ = request(cfg["url"], "/events", token, {"events": [f for _, f in rows]}, opener=opener, timeout=timeout)
    return status


def probe(cfg, *, opener=None) -> tuple:
    """`sink test`: (ok, text). The token file is checked locally; one GET of `<url>/health` (no token sent, no event)."""
    try:
        read_token(cfg["token_file"])
    except ConfigError as e:
        return False, str(e)
    try:
        status, body = request(cfg["url"], "/health", opener=opener)
    except SinkError as e:
        return False, f"the receiver: {e.code}"
    return status == 200, f"http {status}"


class Drainer:
    """Posts the outbox. `step()` is one attempt (testable); `run(stop)` loops with backoff until `stop` is set.

    Never raises out of `run`, never holds the store lock during HTTP, and sleeps on `stop.wait`, so a dead or slow
    receiver costs the crawler nothing. Backoff doubles from 1 s to 300 s with jitter; any success resets it."""

    def __init__(self, store, *, opener=None, timeout=TIMEOUT_S, rng=random.random):
        self.store, self.opener, self.timeout, self.rng = store, opener, timeout, rng
        self.failures = 0
        self.refused_streak = 0                  # consecutive refused facts since the last accepted one

    def _token(self, cfg):
        try:
            return read_token(cfg["token_file"])
        except ConfigError:
            self.store.outbox_note_error("token_unreadable")
            return None

    def step(self) -> int:
        """One drain attempt. Returns the number of facts finished (delivered or refused-and-dropped); -1 on a retryable
        failure (backoff applies); 0 when there is nothing to do (no sink, or an empty outbox)."""
        cfg = self.store.sink_config()
        if cfg is None:
            return 0
        rows = self.store.outbox_batch(BATCH)
        if not rows:
            return 0
        token = self._token(cfg)
        if token is None:
            return -1
        try:
            status = post_batch(cfg, token, rows, opener=self.opener, timeout=self.timeout)
        except SinkError as e:
            self.store.outbox_note_error(e.code)
            return -1
        except ConfigError:                      # the stored URL no longer validates: nothing is sent
            self.store.outbox_note_error("bad_url")
            return -1
        if 200 <= status < 300:
            self.store.outbox_done([i for i, _ in rows])
            self.refused_streak = 0
            return len(rows)
        if status in REFUSED:
            if self.refused_streak >= MAX_CONSECUTIVE_REFUSALS:      # parked: delete nothing until something is accepted
                self.store.outbox_note_error("parked_refusals")
                return -1
            return self._split(cfg, token, rows, status)
        self.store.outbox_note_error(f"http_{status}")
        return -1

    def _split(self, cfg, token, rows, status) -> int:
        """The receiver refused the batch as a whole (one bad fact refuses all): find the bad ones one by one."""
        if len(rows) == 1:
            self.refused_streak += 1
            self.store.outbox_reject([rows[0][0]], status)
            return 1
        done = 0
        for row in rows:
            if self.refused_streak >= MAX_CONSECUTIVE_REFUSALS:
                self.store.outbox_note_error("parked_refusals")
                return done or -1
            try:
                one = post_batch(cfg, token, [row], opener=self.opener, timeout=self.timeout)
            except SinkError as e:
                self.store.outbox_note_error(e.code)
                return done or -1
            if 200 <= one < 300:
                self.refused_streak = 0
                self.store.outbox_done([row[0]])
            elif one in REFUSED:
                self.refused_streak += 1
                self.store.outbox_reject([row[0]], one)
            else:
                self.store.outbox_note_error(f"http_{one}")
                return done or -1
            done += 1
        return done

    def delay(self) -> float:
        base = min(BACKOFF_START_S * 2 ** max(self.failures - 1, 0), BACKOFF_CAP_S)
        return base * (1 + 0.1 * self.rng())

    def run(self, stop: threading.Event, out=None) -> None:
        while not stop.is_set():
            try:
                n = self.step()
            except Exception as e:           # nothing here may end the thread; only the exception type is reported
                n = -1
                if out:
                    out(f"sink drain failed: {type(e).__name__}")
            if n < 0:
                self.failures += 1
                stop.wait(self.delay())
            else:
                self.failures = 0
                if n < BATCH:
                    stop.wait(IDLE_POLL_S)
