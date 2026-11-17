"""Which storage backend is active, and how to open it. Exactly one per instance: PostgreSQL (the default, optionally with TimescaleDB) or SQLite (explicit opt-in).

The choice is a small bootstrap file outside any database (`<instance>/backend.json`), written by `newsfeeder db use`.
`NEWSFEEDER_DB_URL` overrides it (tests, containers): a `postgresql://...` URL selects Postgres, `sqlite` forces SQLite.
The PostgreSQL connection string lives in `<home>/secrets/postgres-<instance>.dsn` (mode 600) or in that environment
variable; it is never stored in a database or repo and never printed: `redact` and `scrub` strip the password from anything
shown. Postgres needs the optional `postgres` extra (psycopg 3 + pool); nothing here imports it unless Postgres is chosen.
"""
import json
import os
import re
import stat
from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

from newsfeeder.errors import ConfigError

ENV_URL = "NEWSFEEDER_DB_URL"
KINDS = ("sqlite", "postgres")
EXTRA_HINT = "the PostgreSQL backend needs the 'postgres' extra: run ./install.sh (it is installed by default; do not pass --no-postgres)"
_URI = re.compile(r"^postgres(ql)?://", re.I)
_KV_PASSWORD = re.compile(r"(\bpassword\s*=\s*)('(?:[^'\\]|\\.)*'|\S+)", re.I)


@dataclass(frozen=True)
class Backend:
    kind: str                    # "sqlite" or "postgres"
    source: str                  # "default", "backend.json" or the environment variable
    dsn: str | None = None       # secret: never print it, use `redact(dsn)`
    schema: str | None = None

    def __repr__(self):         # a stray print or log line cannot leak the DSN
        return f"Backend({self.kind}, source={self.source}, {redact(self.dsn) if self.dsn else '-'})"


def schema_name(instance_name: str) -> str:
    return "newsfeeder_" + instance_name.replace("-", "_")


# ---- the connection string: validate, hide ---------------------------------------------------------------------------
def check_dsn(dsn: str) -> str:
    dsn = (dsn or "").strip()
    if not dsn or "\n" in dsn or "\r" in dsn:
        raise ConfigError("the connection string must be one non-empty line")
    if not _URI.match(dsn) and "=" not in dsn:
        raise ConfigError("the connection string must be a postgresql:// URL or 'host=... dbname=...' pairs")
    return dsn


def redact(dsn: str) -> str:
    """The DSN with its password removed (URL or key=value form); safe to print."""
    if _URI.match(dsn):
        try:
            parts = urlsplit(dsn)
            netloc = parts.netloc
            if "@" in netloc:
                userinfo, host = netloc.rsplit("@", 1)
                netloc = (userinfo.split(":", 1)[0] + ":***@" if ":" in userinfo else userinfo + "@") + host
            query = re.sub(r"(?i)(password=)[^&]*", r"\1***", parts.query)
            return urlunsplit((parts.scheme, netloc, parts.path, query, ""))
        except ValueError:
            return "postgresql://***"
    return _KV_PASSWORD.sub(r"\1***", dsn)


def password_of(dsn: str) -> str | None:
    if _URI.match(dsn):
        try:
            return urlsplit(dsn).password
        except ValueError:
            return None
    m = _KV_PASSWORD.search(dsn)
    return m.group(2).strip("'") if m else None


def scrub(text: str, dsn: str | None) -> str:
    """`text` without the DSN, its password or any `password=` pair."""
    if dsn:
        text = text.replace(dsn, redact(dsn))
        pw = password_of(dsn)
        if pw:
            text = text.replace(pw, "***")
    return _KV_PASSWORD.sub(r"\1***", text)


def describe(dsn: str, schema: str | None = None) -> dict:
    """Host, port, database, user (no password) for `db status`."""
    out = {"host": None, "port": None, "database": None, "user": None}
    if _URI.match(dsn):
        try:
            p = urlsplit(dsn)
            out.update(host=p.hostname, port=p.port, database=p.path.lstrip("/") or None, user=p.username)
        except ValueError:
            pass
    else:
        for k, v in re.findall(r"(\w+)\s*=\s*('(?:[^'\\]|\\.)*'|\S+)", _KV_PASSWORD.sub(r"\1***", dsn)):
            key = {"dbname": "database"}.get(k, k)
            if key in out:
                out[key] = v.strip("'")
    if schema:
        out["schema"] = schema
    return out


# ---- the choice and the DSN file -------------------------------------------------------------------------------------
def read_choice(instance) -> str | None:
    try:
        data = json.loads(instance.backend_file.read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        raise ConfigError(f"{instance.backend_file} is not readable ({type(e).__name__}); fix it or run: newsfeeder db use sqlite")
    kind = data.get("backend") if isinstance(data, dict) else None
    if kind not in KINDS:
        raise ConfigError(f"{instance.backend_file}: backend must be one of {', '.join(KINDS)}")
    return kind


def write_choice(instance, kind: str) -> None:
    if kind not in KINDS:
        raise ConfigError(f"backend must be one of {', '.join(KINDS)}")
    instance.root.mkdir(parents=True, exist_ok=True)
    tmp = instance.backend_file.with_suffix(".tmp")
    tmp.write_text(json.dumps({"backend": kind}) + "\n")
    os.replace(tmp, instance.backend_file)


def save_dsn(instance, dsn: str) -> None:
    """Write the DSN to the secrets directory, private from the first byte (mode 600), replacing the old file atomically."""
    dsn = check_dsn(dsn)
    path = instance.pg_dsn_file
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(dsn + "\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def load_dsn(instance) -> str:
    path = instance.pg_dsn_file
    try:
        mode = path.stat().st_mode
    except FileNotFoundError:
        raise ConfigError(f"no connection string: put it in {path} (mode 600) with 'newsfeeder db use postgres --dsn-stdin'") from None
    if mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise ConfigError(f"{path} must not be readable by others: chmod 600 {path}")
    return check_dsn(path.read_text())


def resolve(instance) -> Backend:
    """The active backend: NEWSFEEDER_DB_URL, else backend.json, else PostgreSQL (the default; no silent fallback to SQLite:
    without a connection string this raises with the way to set one). One compatibility rule: an instance that already has
    a `news.db` and no choice file is an existing SQLite instance and keeps working as SQLite."""
    env = os.environ.get(ENV_URL, "").strip()
    if env:
        if env.lower() in ("sqlite", "sqlite:"):
            return Backend("sqlite", ENV_URL)
        return Backend("postgres", ENV_URL, check_dsn(env), schema_name(instance.name))
    kind = read_choice(instance)
    if kind == "postgres":
        return Backend("postgres", "backend.json", load_dsn(instance), schema_name(instance.name))
    if kind == "sqlite":
        return Backend("sqlite", "backend.json")
    if kind is None and instance.news_db.exists():
        return Backend("sqlite", "existing news.db")
    try:
        return Backend("postgres", "default", load_dsn(instance), schema_name(instance.name))
    except ConfigError as e:
        if kind is None:
            raise ConfigError(f"{e}. PostgreSQL is the default storage: set the connection string with "
                              "'newsfeeder db use postgres --dsn-stdin' (or NEWSFEEDER_DB_URL), "
                              "or choose SQLite explicitly with 'newsfeeder db use sqlite'") from None
        raise


# ---- opening ---------------------------------------------------------------------------------------------------------
def require_psycopg():
    try:
        import psycopg  # noqa: F401
        import psycopg_pool  # noqa: F401
    except ImportError:
        raise ConfigError(EXTRA_HINT) from None


def backend_for(instance, kind: str) -> Backend:
    """A specific backend regardless of the active one (migration)."""
    if kind == "sqlite":
        return Backend("sqlite", "explicit")
    env = os.environ.get(ENV_URL, "").strip()
    dsn = check_dsn(env) if env and env.lower() not in ("sqlite", "sqlite:") else load_dsn(instance)
    return Backend("postgres", "explicit", dsn, schema_name(instance.name))


def open_store(instance, clock=None, *, backend: Backend | None = None, writer: bool = False, readonly: bool = False):
    """The news store of the active (or given) backend. `writer=True` is for the crawler and the daemon: on Postgres it
    takes the single-writer advisory lock and raises ConfigError when another process holds it."""
    backend = backend or resolve(instance)
    if backend.kind == "sqlite":
        from newsfeeder.store import NewsStore
        return NewsStore(instance.news_db, clock, readonly=readonly)
    require_psycopg()
    from newsfeeder.pgstore import PostgresNewsStore
    store = PostgresNewsStore(backend.dsn, backend.schema, clock, readonly=readonly)
    if writer:
        try:
            store.acquire_writer_lock()
        except BaseException:
            store.close()
            raise
    return store


def auth_target(instance, store):
    """What `AuthStore` opens: the SQLite file, or (Postgres) the store's own database handle."""
    return instance.auth_db if store.kind == "sqlite" else store.db


def open_auth(instance, store, clock):
    from newsfeeder.auth import AuthStore
    return AuthStore(auth_target(instance, store), clock)
