"""Shared fixtures: a temp NEWSFEEDER_HOME and a no-network guard (loopback stays allowed)."""
import itertools
import os
import socket

import pytest

LOOPBACK = {"127.0.0.1", "::1", "localhost"}


@pytest.fixture(autouse=True)
def temp_home(tmp_path, monkeypatch):
    """Tests never touch the real ~/.newsfeeder."""
    home = tmp_path / "newsfeeder_home"
    home.mkdir()
    monkeypatch.setenv("NEWSFEEDER_HOME", str(home))
    for var in ("NEWSFEEDER_PORT", "NEWSFEEDER_INSTANCE", "NEWSFEEDER_CONTACT", "NEWSFEEDER_DB_URL"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("NEWSFEEDER_DB_URL", "sqlite")      # the default backend is PostgreSQL; fast unit tests opt in to SQLite
    return home


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    real_connect = socket.socket.connect

    def guarded(self, address, *args, **kwargs):
        if self.family in (socket.AF_INET, socket.AF_INET6):
            host = address[0] if isinstance(address, tuple) else address
            if host not in LOOPBACK:
                raise RuntimeError(f"network access blocked in tests: {host}")
        return real_connect(self, address, *args, **kwargs)

    monkeypatch.setattr(socket.socket, "connect", guarded)


# ---- the two storage backends ------------------------------------------------------------------------------------
# Postgres tests run only when NEWSFEEDER_TEST_PG_DSN points at a reachable PostgreSQL (a local one: the no-network guard
# above lets loopback and unix sockets through); each test gets its own schema and drops it afterwards.
PG_DSN = os.environ.get("NEWSFEEDER_TEST_PG_DSN", "").strip()
_schemas = itertools.count()


def pg_skip_reason():
    if not PG_DSN:
        return "set NEWSFEEDER_TEST_PG_DSN to a local PostgreSQL to run the Postgres backend tests"
    try:
        import psycopg  # noqa: F401
        import psycopg_pool  # noqa: F401
    except ImportError:
        return "the postgres extra (psycopg, psycopg-pool) is not installed"
    return None


needs_pg = pytest.mark.skipif(pg_skip_reason() is not None, reason=pg_skip_reason() or "")


@pytest.fixture
def pg_dsn():
    reason = pg_skip_reason()
    if reason:
        pytest.skip(reason)
    return PG_DSN


@pytest.fixture
def pg_schema(pg_dsn):
    """A fresh schema name, dropped after the test."""
    import psycopg
    name = f"nftest_{os.getpid()}_{next(_schemas)}"
    yield name
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=needs_pg)])
def store_kind(request):
    return request.param


@pytest.fixture
def make_store(tmp_path):
    """make_store(kind, clock) -> an open store of that backend, closed (and its schema dropped) after the test."""
    from newsfeeder.clock import FakeClock
    opened, schemas = [], []

    def make(kind, clock=None):
        clock = clock or FakeClock()
        if kind == "sqlite":
            from newsfeeder.store import NewsStore
            s = NewsStore(tmp_path / f"news{len(opened)}.db", clock)
        else:
            from newsfeeder.pgstore import PostgresNewsStore
            schemas.append(f"nftest_{os.getpid()}_{next(_schemas)}")
            s = PostgresNewsStore(PG_DSN, schemas[-1], clock)
        opened.append(s)
        return s

    yield make
    for s in opened:
        s.close()
    if schemas:
        import psycopg
        with psycopg.connect(PG_DSN, autocommit=True) as c:
            for name in schemas:
                c.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")
