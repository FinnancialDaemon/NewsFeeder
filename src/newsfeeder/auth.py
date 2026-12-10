"""API token store over SQLite `newsfeeder-auth.db`.

Tokens are opaque bearer strings `nf_<id>_<secret>`. Only a SHA-256 of the secret is stored (the secret is 256 bits of
randomness, so a fast hash is enough). Every verification and every change is written to the audit table; error
messages and audit rows never contain a secret. Tokens are created by the person running the CLI on this machine
(file permission 600 on the database is the gate); there is no admin passphrase and no network route to create one.
Scopes: `read:untrusted` (raw title and body of news items: the only scope the routes accept) and `read`
(reserved, holds no route).
"""
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from newsfeeder.errors import AuthError, ConfigError

SCHEMA_VERSION = 1
SCOPES = frozenset({"read", "read:untrusted"})
DAY = timedelta(days=1)
MAX_TTL = 90 * DAY
MAX_GRACE = DAY                       # an old secret never outlives a rotation by more than this
NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,39}\Z")
ID_RE = re.compile(r"^[0-9a-f]{16}\Z")
SECRET_RE = re.compile(r"^[0-9a-f]{64}\Z")
TTL_RE = re.compile(r"^([0-9]+)([dhm])\Z")

SCHEMA = """
CREATE TABLE tokens (
    id TEXT PRIMARY KEY, name TEXT NOT NULL, scopes TEXT NOT NULL,
    secret_hash TEXT NOT NULL, prev_hash TEXT, prev_valid_until TEXT,
    created_at TEXT NOT NULL, expires_at TEXT NOT NULL, revoked_at TEXT,
    last_used_at TEXT, call_count INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX tokens_active_name ON tokens(name) WHERE revoked_at IS NULL;
CREATE TABLE audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, token_id TEXT, name TEXT,
    event TEXT NOT NULL, detail TEXT NOT NULL, ok INTEGER NOT NULL
);
PRAGMA user_version = 1;
"""


@dataclass(frozen=True)
class TokenInfo:
    id: str
    name: str
    scopes: tuple
    created_at: datetime
    expires_at: datetime
    revoked_at: datetime | None
    last_used_at: datetime | None
    call_count: int

    def status(self, now: datetime) -> str:
        if self.revoked_at is not None:
            return "revoked"
        return "expired" if now >= self.expires_at else "active"


@dataclass(frozen=True)
class AuditRow:
    id: int
    at: datetime
    token_id: str | None
    name: str | None
    event: str
    detail: str
    ok: bool


def parse_ttl(text) -> timedelta:
    """'30d', '12h' or '90m' -> timedelta."""
    if text is None:
        raise AuthError("ttl is required: use a number and d, h or m (for example 30d)")
    if isinstance(text, timedelta):
        ttl = text
    else:
        m = TTL_RE.match(str(text).strip())
        if not m:
            raise AuthError(f"bad ttl {text!r}: use a number and d, h or m (for example 30d)")
        try:
            ttl = timedelta(**{{"d": "days", "h": "hours", "m": "minutes"}[m.group(2)]: int(m.group(1))})
        except OverflowError:
            raise AuthError(f"ttl too large: {text!r}") from None
    if ttl <= timedelta(0):
        raise AuthError("ttl must be positive")
    return ttl


def _ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _from_ts(text):
    return datetime.fromisoformat(text) if text else None


def _sha(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


def _split_list(value):
    if value is None:
        return []
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return list(value)


def _parse_token(token):
    """Return (id, secret) or None when the string is not shaped like a token."""
    if not isinstance(token, str):
        return None
    parts = token.split("_", 2)
    if len(parts) != 3 or parts[0] != "nf" or not ID_RE.match(parts[1]) or not SECRET_RE.match(parts[2]):
        return None
    return parts[1], parts[2]


class AuthStore:
    def __init__(self, path, clock):
        """`path`: the SQLite file; or a `pgdb.PgDb` (the Postgres backend: the token tables live in the same schema as the
        news, created by the store, and the pool belongs to the store, so `close` leaves it open)."""
        self.clock = clock
        if not isinstance(path, (str, os.PathLike)):
            self.path, self._db, self._owns = None, path, False
            self._integrity = path.integrity_errors
            return
        self._owns, self._integrity = True, (sqlite3.IntegrityError,)
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Created private from the first byte; the busy timeout lets the CLI and API handlers wait for each other.
        os.close(os.open(self.path, os.O_WRONLY | os.O_CREAT, 0o600))
        os.chmod(self.path, 0o600)
        self._db = sqlite3.connect(self.path, timeout=15.0)
        self._db.row_factory = sqlite3.Row
        try:
            version = self._db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                self._db.executescript(SCHEMA)
            elif version != SCHEMA_VERSION:
                raise ConfigError(f"unknown auth database schema version {version}; refusing to use it")
        except BaseException:
            self._db.close()
            raise

    def end_failed_transaction(self):
        """After a failed `with` block (e.g. a COMMIT that raised) make sure no transaction is left open on this connection,
        so the next read sees only what is really committed. The Postgres wrapper already ended its transaction on exit."""
        if getattr(self._db, "in_transaction", False):
            self._db.rollback()

    def close(self):
        if self._owns:
            self._db.close()

    # ---- helpers -------------------------------------------------------------------------
    def _now(self) -> datetime:
        return self.clock.now().astimezone(timezone.utc)

    def _audit(self, event, *, token_id=None, name=None, detail="", ok=True):
        """Insert an audit row; the caller owns the transaction."""
        self._db.execute("INSERT INTO audit (at, token_id, name, event, detail, ok) VALUES (?,?,?,?,?,?)",
                         (_ts(self._now()), token_id, name, event, detail, 1 if ok else 0))

    def _deny(self, event, message, *, token_id=None, name=None, detail=None):
        with self._db:
            self._audit(event, token_id=token_id, name=name, detail=detail or message, ok=False)
        raise AuthError(message)

    def _info(self, row) -> TokenInfo:
        return TokenInfo(row["id"], row["name"], tuple(json.loads(row["scopes"])), _from_ts(row["created_at"]),
                         _from_ts(row["expires_at"]), _from_ts(row["revoked_at"]), _from_ts(row["last_used_at"]),
                         row["call_count"])

    def _get(self, selector):
        """Find a token by id, else by name (an unrevoked one is preferred)."""
        row = self._db.execute("SELECT * FROM tokens WHERE id=?", (selector,)).fetchone()
        if row is None:
            row = self._db.execute("SELECT * FROM tokens WHERE name=? "
                                   "ORDER BY (revoked_at IS NULL) DESC, created_at DESC LIMIT 1", (selector,)).fetchone()
        if row is None:
            raise AuthError(f"no such token: {selector}")
        return row

    # ---- operations ----------------------------------------------------------------------
    def create(self, name, scopes=("read:untrusted",), *, ttl, deliver=None):
        """Create a token. Returns (id, token_string); the string is shown once and never stored.
        `deliver(token)`, if given, runs inside the transaction before it commits: when it raises, nothing is created."""
        def deny(message):
            self._deny("create", message, name=name)

        if not isinstance(name, str) or not NAME_RE.match(name):
            deny("bad token name: use lowercase letters, digits, '-', '_' or '.' (max 40)")
        scopes = sorted(set(_split_list(scopes)))
        if not scopes:
            deny("a token needs at least one scope")
        bad = [s for s in scopes if s not in SCOPES]
        if bad:
            deny(f"scope not allowed: {', '.join(bad)}; known: {', '.join(sorted(SCOPES))}")
        try:
            ttl = parse_ttl(ttl)      # required: no library default; None is refused
        except AuthError as e:
            deny(str(e))
        if ttl > MAX_TTL:
            deny(f"ttl too long: the maximum is {MAX_TTL}")
        if self._db.execute("SELECT 1 FROM tokens WHERE name=? AND revoked_at IS NULL", (name,)).fetchone():
            deny(f"an active token named {name!r} exists; revoke or rotate it first")
        token_id = secrets.token_hex(8)
        secret = secrets.token_hex(32)
        now = self._now()
        try:
            with self._db:
                self._db.execute("INSERT INTO tokens (id, name, scopes, secret_hash, created_at, expires_at) "
                                 "VALUES (?,?,?,?,?,?)",
                                 (token_id, name, json.dumps(scopes), _sha(secret), _ts(now), _ts(now + ttl)))
                self._audit("create", token_id=token_id, name=name, detail=f"scopes={','.join(scopes)} ttl={ttl}")
                if deliver is not None:
                    deliver(f"nf_{token_id}_{secret}")
        except self._integrity:  # another process created the same name between our check and insert
            deny(f"an active token named {name!r} exists; revoke or rotate it first")
        return token_id, f"nf_{token_id}_{secret}"

    def verify(self, token, required_scope=None, audit=True) -> TokenInfo:
        def fail(public, detail, token_id=None, name=None):
            with self._db:
                if audit:
                    self._audit("verify", token_id=token_id, name=name, detail=detail, ok=False)
            error = AuthError(public)
            error.token_id = token_id           # known once the id parsed; lets the API audit the endpoint
            raise error

        parsed = _parse_token(token)
        if parsed is None:
            fail("invalid token", "malformed token")
        token_id, secret = parsed
        row = self._db.execute("SELECT * FROM tokens WHERE id=?", (token_id,)).fetchone()
        if row is None:
            fail("invalid token", "unknown token id", token_id=token_id)
        now = self._now()
        digest = _sha(secret)
        ok = hmac.compare_digest(digest, row["secret_hash"])
        if not ok and row["prev_hash"] and now < _from_ts(row["prev_valid_until"]):
            ok = hmac.compare_digest(digest, row["prev_hash"])
        if not ok:
            fail("invalid token", "wrong secret", token_id=token_id, name=row["name"])
        info = self._info(row)
        ctx = {"token_id": token_id, "name": row["name"]}
        if info.revoked_at is not None:
            fail("token revoked", "revoked token used", **ctx)
        if now >= info.expires_at:
            fail("token expired", "expired token used", **ctx)
        if required_scope is not None and required_scope not in info.scopes:
            fail(f"missing scope: {required_scope}", f"scope {required_scope} not held", **ctx)
        if audit:
            with self._db:
                self._db.execute("UPDATE tokens SET last_used_at=?, call_count=call_count+1 WHERE id=?",
                                 (_ts(now), token_id))
                self._audit("verify", detail=f"scope={required_scope}", **ctx)
        return self._info(self._db.execute("SELECT * FROM tokens WHERE id=?", (token_id,)).fetchone())

    def audit_call(self, info: TokenInfo, endpoint: str, status: int):
        """Audit one API call by a verified token: endpoint and HTTP status. Never a secret or a body."""
        with self._db:
            self._audit("call", token_id=info.id, name=info.name, detail=f"{endpoint} -> {status}", ok=status < 400)

    def audit_denied(self, error: AuthError, endpoint: str, status: int):
        """Audit the endpoint of a call `verify` refused, when the token itself was recognised (wrong scope)."""
        token_id = getattr(error, "token_id", None)
        row = self._db.execute("SELECT * FROM tokens WHERE id=?", (token_id,)).fetchone() if token_id else None
        if row is not None:
            self.audit_call(self._info(row), endpoint, status)

    def list(self, active_only=False):
        now = self._now()
        infos = [self._info(r) for r in self._db.execute("SELECT * FROM tokens ORDER BY created_at, name")]
        return [i for i in infos if not active_only or i.status(now) == "active"]

    def rotate(self, selector, grace=timedelta(0), deliver=None):
        """New secret, same id and scopes; expiry restarts from now with the same lifetime. The old secret stays
        valid for `grace`. `deliver(token)`, if given, runs inside the transaction before it commits: when it raises,
        nothing is committed."""
        row = self._get(selector)
        ctx = {"token_id": row["id"], "name": row["name"]}
        if row["revoked_at"] is not None:
            self._deny("rotate", "token is revoked", **ctx)
        if grace < timedelta(0):
            self._deny("rotate", "grace cannot be negative", **ctx)
        if grace > MAX_GRACE:
            self._deny("rotate", f"grace too long: the maximum is {MAX_GRACE}", **ctx)
        secret = secrets.token_hex(32)
        now = self._now()
        lifetime = _from_ts(row["expires_at"]) - _from_ts(row["created_at"])
        prev_hash, prev_until = (row["secret_hash"], _ts(now + grace)) if grace > timedelta(0) else (None, None)
        with self._db:
            self._db.execute("UPDATE tokens SET secret_hash=?, prev_hash=?, prev_valid_until=?, expires_at=? WHERE id=?",
                             (_sha(secret), prev_hash, prev_until, _ts(now + lifetime), row["id"]))
            self._audit("rotate", detail=f"grace={grace}", **ctx)
            if deliver is not None:
                deliver(f"nf_{row['id']}_{secret}")
        return row["id"], f"nf_{row['id']}_{secret}"

    def revoke(self, selector):
        row = self._get(selector)
        if row["revoked_at"] is not None:
            self._deny("revoke", "token is already revoked", token_id=row["id"], name=row["name"])
        with self._db:
            self._db.execute("UPDATE tokens SET revoked_at=? WHERE id=?", (_ts(self._now()), row["id"]))
            self._audit("revoke", token_id=row["id"], name=row["name"])
        return row["id"]

    def audit(self, since=None, token=None, failed_only=False, limit=None):
        sql, args = "SELECT * FROM audit WHERE 1=1", []
        if since is not None:
            sql += " AND at >= ?"
            args.append(_ts(since))
        if token is not None:
            sql += " AND (token_id=? OR name=?)"
            args += [token, token]
        if failed_only:
            sql += " AND ok=0"
        sql += " ORDER BY id"
        if limit is not None:
            sql += " LIMIT ?"
            args.append(limit)
        return [AuditRow(r["id"], _from_ts(r["at"]), r["token_id"], r["name"], r["event"], r["detail"], bool(r["ok"]))
                for r in self._db.execute(sql, args).fetchall()]
