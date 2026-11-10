"""The DBA role script (scripts/create_pg_role.sql): exists, holds no password, has the expected structure.
The run against a real server needs NEWSFEEDER_TEST_PG_DSN (a superuser/CREATEROLE DSN) and psql; otherwise it skips."""
import os
import re
import shutil
import subprocess
import uuid
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit
SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "create_pg_role.sql"


def _text():
    return SCRIPT.read_text()


def test_script_exists():
    assert SCRIPT.is_file()


def test_no_password_literal():
    t = _text()
    assert not re.search(r"(?i)\bPASSWORD\s+'", t)                 # CREATE/ALTER ROLE ... PASSWORD 'x'
    assert not re.search(r"postgres(ql)?://[^\s/@]+:[^\s/@]+@", t)   # DSN with a password
    assert "\\password" in t                                       # asked by psql, hidden


def test_structure():
    t = _text()
    assert t.count("\\set ON_ERROR_STOP on") == 1
    for v in ("role", "dbname"):
        assert f":{{?{v}}}" in t and f":'{v}'" in t
    assert t.count("\\if") == t.count("\\endif")
    for a in ("LOGIN", "NOSUPERUSER", "NOCREATEDB", "NOCREATEROLE", "NOREPLICATION", "NOBYPASSRLS"):
        assert a in t
    assert "GRANT CONNECT, CREATE ON DATABASE" in t
    assert not re.search(r"(?im)^\s*(GRANT ALL|ALTER ROLE\s+\S+\s+SUPERUSER|CREATE EXTENSION)", t)
    assert "%I" in t and t.count("%s") == 1                        # identifiers quoted; %s only for the int-cast connlimit
    assert "(:'connlimit')::int" in t
    assert "set_password" in t and "skip_password" not in t        # password is opt-in
    assert "NOINHERIT" not in t                                    # same attribute list as DataFeeder's script


def test_doc_mentions_script():
    doc = (SCRIPT.parent.parent / "docs" / "install.md").read_text()
    assert "scripts/create_pg_role.sql" in doc


@pytest.mark.skipif(not os.environ.get("NEWSFEEDER_TEST_PG_DSN") or not shutil.which("psql"),
                    reason="needs NEWSFEEDER_TEST_PG_DSN and psql")
def test_runs_twice_without_password():
    dsn = os.environ["NEWSFEEDER_TEST_PG_DSN"]
    name = "nf_role_" + uuid.uuid4().hex[:8]
    def psql(*args, inp=None):
        return subprocess.run(["psql", "-X", dsn, "-v", "ON_ERROR_STOP=1", *args], capture_output=True, text=True, input=inp)
    try:
        for _ in range(2):
            r = psql("-v", f"role={name}", "-v", f"dbname={name}", "-v", "connlimit=5", "-f", str(SCRIPT))
            assert r.returncode == 0, r.stderr
        chk = psql("-tA", "-c", f"SELECT rolsuper OR rolcreatedb OR rolcreaterole FROM pg_roles WHERE rolname='{name}'")
        assert chk.stdout.strip() == "f"
    finally:
        psql("-c", f'DROP DATABASE IF EXISTS "{name}"')
        psql("-c", f'DROP ROLE IF EXISTS "{name}"')
