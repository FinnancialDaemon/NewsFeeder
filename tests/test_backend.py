"""Backend choice, the connection string's secrecy, and the core running without the postgres extra. No Postgres needed."""
import ast
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from newsfeeder import cli as nf_cli
from newsfeeder import dbconfig
from newsfeeder.clock import FakeClock
from newsfeeder.config import get_instance
from newsfeeder.errors import ConfigError

pytestmark = pytest.mark.unit
SRC = Path(__file__).resolve().parents[1] / "src" / "newsfeeder"
SECRET = "s3cr3tPassw0rd"
URL = f"postgresql://feeder:{SECRET}@db.example.com:5432/market"


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, stdin=None, monkeypatch=None):
    lines = []
    if stdin is not None:
        import io
        monkeypatch.setattr(sys, "stdin", io.StringIO(stdin))
    code = nf_cli.run(nf_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)), clock=FakeClock())
    return code, "\n".join(lines)


def test_default_is_postgres_and_fails_clearly_without_a_dsn(inst, monkeypatch):
    monkeypatch.delenv("NEWSFEEDER_DB_URL")
    with pytest.raises(ConfigError) as e:
        dbconfig.resolve(inst)
    assert "no connection string" in str(e.value) and "db use postgres --dsn-stdin" in str(e.value) and "db use sqlite" in str(e.value)
    assert not inst.news_db.exists() and not inst.backend_file.exists()      # no silent SQLite fallback, nothing created
    code, text = cli(inst, "status")
    assert code == 1 and "error:" in text and not inst.news_db.exists()


def test_default_with_a_saved_dsn_is_postgres(inst, monkeypatch):
    monkeypatch.delenv("NEWSFEEDER_DB_URL")
    dbconfig.save_dsn(inst, URL)
    be = dbconfig.resolve(inst)
    assert (be.kind, be.source, be.schema) == ("postgres", "default", "newsfeeder_paper")
    assert SECRET not in repr(be)


def test_existing_sqlite_instance_keeps_working(inst, monkeypatch):
    monkeypatch.delenv("NEWSFEEDER_DB_URL")
    inst.news_db.parent.mkdir(parents=True, exist_ok=True)
    inst.news_db.write_bytes(b"")
    be = dbconfig.resolve(inst)
    assert (be.kind, be.source) == ("sqlite", "existing news.db")


def test_use_sqlite_writes_the_bootstrap_file_outside_the_database(inst, monkeypatch):
    monkeypatch.delenv("NEWSFEEDER_DB_URL")
    code, text = cli(inst, "db", "use", "sqlite")
    assert code == 0 and json.loads(inst.backend_file.read_text()) == {"backend": "sqlite"}
    assert dbconfig.resolve(inst).source == "backend.json" and "next daemon" in text
    assert "backend: sqlite (from backend.json)" in cli(inst, "db", "status")[1]


def test_env_url_overrides_the_file(inst, monkeypatch):
    dbconfig.write_choice(inst, "sqlite")
    monkeypatch.setenv("NEWSFEEDER_DB_URL", URL)
    be = dbconfig.resolve(inst)
    assert be.kind == "postgres" and be.source == "NEWSFEEDER_DB_URL" and be.schema == "newsfeeder_paper"
    monkeypatch.setenv("NEWSFEEDER_DB_URL", "sqlite")
    assert dbconfig.resolve(inst).kind == "sqlite"
    monkeypatch.setenv("NEWSFEEDER_DB_URL", "   ")               # empty counts as unset
    assert dbconfig.resolve(inst).source == "backend.json"


def test_a_broken_choice_file_or_bad_value_is_an_error_not_a_silent_default(inst, monkeypatch):
    monkeypatch.delenv("NEWSFEEDER_DB_URL")
    inst.root.mkdir(parents=True)
    inst.backend_file.write_text("{nope")
    with pytest.raises(ConfigError):
        dbconfig.resolve(inst)
    inst.backend_file.write_text('{"backend": "mysql"}')
    with pytest.raises(ConfigError, match="must be one of"):
        dbconfig.resolve(inst)
    with pytest.raises(ConfigError):
        dbconfig.write_choice(inst, "mysql")


def test_dsn_file_is_private_and_a_loose_one_is_refused(inst):
    dbconfig.save_dsn(inst, URL)
    assert stat.S_IMODE(inst.pg_dsn_file.stat().st_mode) == 0o600 and inst.pg_dsn_file.parent == inst.secrets_dir
    assert dbconfig.load_dsn(inst) == URL
    inst.pg_dsn_file.chmod(0o644)
    with pytest.raises(ConfigError, match="chmod 600") as e:
        dbconfig.load_dsn(inst)
    assert SECRET not in str(e.value)


@pytest.mark.parametrize("bad", ["", "   ", "line1\nline2", "just words", "mysql://x"])
def test_bad_connection_strings_are_refused(bad):
    with pytest.raises(ConfigError):
        dbconfig.check_dsn(bad)


@pytest.mark.parametrize("dsn", [URL, f"host=h dbname=d user=u password={SECRET}", f"host=h password='{SECRET}' dbname=d",
                                 f"postgresql://h/d?user=u&password={SECRET}"])
def test_redact_and_scrub_remove_the_password(dsn):
    assert SECRET not in dbconfig.redact(dsn)
    assert SECRET not in dbconfig.scrub(f"connection to {dsn} failed; password={SECRET} rejected", dsn)
    assert SECRET not in repr(dbconfig.Backend("postgres", "x", dsn, "s")) and SECRET not in str(dbconfig.describe(dsn, "s"))


def test_describe_shows_host_database_user_only():
    assert dbconfig.describe(URL, "newsfeeder_paper") == {"host": "db.example.com", "port": 5432, "database": "market",
                                                           "user": "feeder", "schema": "newsfeeder_paper"}


def test_use_postgres_without_the_extra_says_how_to_install_it(inst, monkeypatch):
    monkeypatch.setitem(sys.modules, "psycopg", None)                # makes `import psycopg` fail
    code, text = cli(inst, "db", "use", "postgres", "--dsn-stdin", stdin=URL + "\n", monkeypatch=monkeypatch)
    assert code == 1 and "postgres' extra" in text and SECRET not in text
    assert not inst.backend_file.exists()                             # nothing was switched


def test_use_postgres_saves_the_dsn_without_printing_it_and_status_hides_the_password(inst, monkeypatch):
    monkeypatch.delenv("NEWSFEEDER_DB_URL")
    code, text = cli(inst, "db", "use", "postgres", "--dsn-stdin", "--no-check", stdin=URL + "\n", monkeypatch=monkeypatch)
    assert code == 0 and SECRET not in text and str(inst.pg_dsn_file) in text
    assert json.loads(inst.backend_file.read_text()) == {"backend": "postgres"}
    assert stat.S_IMODE(inst.pg_dsn_file.stat().st_mode) == 0o600
    monkeypatch.setitem(sys.modules, "psycopg", None)
    code, text = cli(inst, "db", "status")
    assert "backend: postgres (from backend.json)" in text and "host=db.example.com" in text and SECRET not in text


def test_use_postgres_without_any_dsn_is_refused(inst):
    code, text = cli(inst, "db", "use", "postgres", "--no-check")
    assert code == 1 and "no connection string" in text and not inst.backend_file.exists()


def test_migrate_needs_two_different_backends(inst):
    code, text = cli(inst, "db", "migrate", "--from", "sqlite", "--to", "sqlite")
    assert code == 1 and "different" in text


def test_core_modules_do_not_import_psycopg_at_module_level():
    allowed = {"pgdb.py", "pgstore.py"}                               # imported only when Postgres is active
    for path in SRC.glob("*.py"):
        if path.name in allowed:
            continue
        for node in ast.parse(path.read_text()).body:
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert not any(n.split(".")[0] in ("psycopg", "psycopg_pool", "newsfeeder.pgdb", "newsfeeder.pgstore") for n in names), path.name


def test_the_core_runs_and_imports_no_psycopg_with_sqlite(tmp_path):
    code = ("import sys\nfrom newsfeeder import cli, daemon, api, dbconfig\n"
            "from newsfeeder.config import get_instance\n"
            "i = get_instance('x', sys.argv[1])\n"
            "s = dbconfig.open_store(i)\ns.set_setting('k', 1, actor='t', reason='t')\nassert s.get_setting('k') == 1\ns.close()\n"
            "assert 'psycopg' not in sys.modules and 'psycopg_pool' not in sys.modules\nprint('ok')")
    r = subprocess.run([sys.executable, "-c", code, str(tmp_path)], capture_output=True, text=True,
                       env={**os.environ, "PYTHONPATH": str(SRC.parent)})
    assert r.returncode == 0 and r.stdout.strip() == "ok", r.stderr


def test_a_failed_connection_check_does_not_replace_the_saved_connection_string(inst, monkeypatch):
    """Review finding: `db use postgres --dsn-stdin` saved the new string before testing it, which could overwrite the working one."""
    pytest.importorskip("psycopg")
    pytest.importorskip("psycopg_pool")
    dbconfig.save_dsn(inst, URL)
    bad = "postgresql://u:hunter2@127.0.0.1:1/db?connect_timeout=2"
    code, text = cli(inst, "db", "use", "postgres", "--dsn-stdin", stdin=bad + "\n", monkeypatch=monkeypatch)
    assert code == 1 and "hunter2" not in text
    assert dbconfig.load_dsn(inst) == URL and not inst.backend_file.exists()
