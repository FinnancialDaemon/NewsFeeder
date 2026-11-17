"""install.sh and setup.sh: argument parsing, idempotency, validation, non-interactive and piped interactive setup.

Offline. install.sh runs against a stub Python that logs its calls; setup.sh drives the real `newsfeeder` command
against a temp home.
"""
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
BASH = shutil.which("bash")
NF_BIN = Path(sys.executable).parent / "newsfeeder"
pytestmark = pytest.mark.unit

STUB_PY = """#!/usr/bin/env bash
echo "$0 $*" >> "$STUB_LOG"
case "$1" in
  -c) echo "${STUB_VERSION:-3.12}" ;;
  -m)
    if [ "$2" = venv ]; then
      mkdir -p "$3/bin"; cp "$0" "$3/bin/python"; chmod +x "$3/bin/python"
    elif [ "$2" = pip ] && [ "$3" = check ]; then echo "No broken requirements found."
    fi ;;
esac
"""


def sh(script, *args, env=None, stdin=None, cwd=None):
    e = dict(os.environ)
    e.update(env or {})
    e = {k: v for k, v in e.items() if v is not None}        # env={'X': None} unsets X
    return subprocess.run([BASH, str(script), *args], input=stdin, capture_output=True, text=True, env=e,
                          cwd=cwd, timeout=120)


@pytest.fixture
def inst_dir(tmp_path):
    """A copy of the install files with a stub python, so nothing real is installed."""
    d = tmp_path / "repo"
    d.mkdir()
    for f in ("install.sh", "requirements.lock", "requirements-mcp.lock", "requirements-postgres.lock"):
        shutil.copy(ROOT / f, d / f)
    stub = tmp_path / "py312"
    stub.write_text(STUB_PY)
    stub.chmod(0o755)
    log = tmp_path / "stub.log"
    return d, stub, {"STUB_LOG": str(log)}, log


# ---- syntax and help ------------------------------------------------------------------------------------------
@pytest.mark.parametrize("script", ["install.sh", "setup.sh"])
def test_bash_syntax(script):
    assert subprocess.run([BASH, "-n", str(ROOT / script)]).returncode == 0
    assert os.access(ROOT / script, os.X_OK)


@pytest.mark.parametrize("script", ["install.sh", "setup.sh"])
def test_help_and_unknown_option(script):
    r = sh(ROOT / script, "-h")
    assert r.returncode == 0 and "Usage:" in r.stdout
    r = sh(ROOT / script, "--bogus")
    assert r.returncode == 2 and "unknown option" in r.stderr


# ---- install.sh -----------------------------------------------------------------------------------------------
def test_install_runs_steps_and_is_idempotent(inst_dir):
    d, stub, env, log = inst_dir
    r = sh(d / "install.sh", "--python", str(stub), env=env)
    assert r.returncode == 0, r.stderr
    calls = log.read_text()
    assert "-m venv" in calls and "requirements.lock -r requirements-mcp.lock" in calls
    assert "--no-deps -e .[mcp,postgres]" in calls and "-m pip check" in calls
    assert "next step: ./setup.sh" in r.stdout
    assert (d / ".venv/bin/python").exists()
    log.write_text("")
    r2 = sh(d / "install.sh", "--python", str(stub), env=env)
    assert r2.returncode == 0 and ".venv exists: kept" in r2.stdout
    assert "-m venv" not in log.read_text()          # second run does not recreate the environment


def test_install_no_mcp_and_with_tests(inst_dir):
    d, stub, env, log = inst_dir
    assert sh(d / "install.sh", "--python", str(stub), "--no-mcp", env=env).returncode == 0
    calls = log.read_text()
    assert "requirements-mcp.lock" not in calls and "-e .[postgres]" in calls and "[mcp" not in calls
    log.write_text("")
    assert sh(d / "install.sh", "--python", str(stub), "--with-tests", env=env).returncode == 0
    assert "-e .[mcp,postgres,test]" in log.read_text()
    log.write_text("")
    assert sh(d / "install.sh", "--python", str(stub), "--no-mcp", "--with-tests", env=env).returncode == 0
    assert "-e .[postgres,test]" in log.read_text()


def test_install_dry_run_changes_nothing(inst_dir):
    d, stub, env, log = inst_dir
    r = sh(d / "install.sh", "--python", str(stub), "--dry-run", env=env)
    assert r.returncode == 0 and "[dry-run]" in r.stdout and "nothing was changed" in r.stdout
    assert not (d / ".venv").exists()
    assert "-m" not in log.read_text()               # only the version probe ran


def test_install_wrong_python_version(inst_dir):
    d, stub, env, _ = inst_dir
    r = sh(d / "install.sh", "--python", str(stub), env={**env, "STUB_VERSION": "3.11"})
    assert r.returncode == 1 and "need 3.12" in r.stderr and not (d / ".venv").exists()


def test_install_missing_python_message(inst_dir, tmp_path):
    d, _, _, _ = inst_dir
    bindir = tmp_path / "emptybin"
    bindir.mkdir()
    for tool in ("dirname", "cat"):
        (bindir / tool).symlink_to(shutil.which(tool))
    r = sh(d / "install.sh", env={"PATH": str(bindir)})
    assert r.returncode == 1
    assert "brew install python@3.12" in r.stderr and "apt install python3.12" in r.stderr
    r = sh(d / "install.sh", "--python", str(tmp_path / "nope"), env={"PATH": str(bindir)})
    assert r.returncode == 1 and "not found" in r.stderr
    r = sh(d / "install.sh", "--python", env={"PATH": str(bindir)})
    assert r.returncode == 2


# ---- setup.sh -------------------------------------------------------------------------------------------------
needs_nf = pytest.mark.skipif(not NF_BIN.exists(), reason="newsfeeder is not installed in this environment")


@pytest.fixture
def home(tmp_path):
    return tmp_path / "nfhome"


def setup(home, *args, stdin=None, env=None):
    e = {"NEWSFEEDER_BIN": str(NF_BIN), "HOME": str(home.parent)}
    e.update(env or {})
    return sh(ROOT / "setup.sh", "--home", str(home), "--instance", "t", *args, env=e, stdin=stdin)


def settings_in_db(home):
    db = home / "instances" / "t" / "news.db"
    if not db.exists():
        return {}
    con = sqlite3.connect(db)
    try:
        return {k: v for k, v in con.execute("select key, value from settings")}
    except sqlite3.OperationalError:
        return {}
    finally:
        con.close()


def test_setup_needs_install(home, tmp_path):
    r = sh(ROOT / "setup.sh", "--non-interactive", env={"NEWSFEEDER_BIN": str(tmp_path / "missing")})
    assert r.returncode == 1 and "run ./install.sh first" in r.stderr


@needs_nf
def test_setup_no_flags_enables_nothing(home):
    r = setup(home, "--non-interactive")
    assert r.returncode == 0, r.stderr
    assert "enabled sources: none" in r.stdout and "Next commands" in r.stdout
    s = settings_in_db(home)
    assert not any(k in s for k in ("news_sources", "news_allowed_domains", "news_watchlist", "contact"))
    assert not (home / "secrets").exists()


@needs_nf
def test_setup_non_interactive_full(home):
    tok = home / "secrets" / "mcp.token"
    r = setup(home, "--non-interactive", "--contact", "me@corp.com", "--allow-domain", "www.federalreserve.gov",
              "--allow-domain", "WWW.SEC.GOV", "--enable-source", "fed_press:900", "--watch", "NVDA:Nvidia",
              "--watch", "aapl", "--create-token", "--register-mcp")
    assert r.returncode == 0, r.stdout + r.stderr
    s = settings_in_db(home)
    assert "me@corp.com" in s["contact"]
    assert "www.federalreserve.gov" in s["news_allowed_domains"] and "www.sec.gov" in s["news_allowed_domains"]
    assert "fed_press" in s["news_sources"] and "900" in s["news_sources"]
    assert "NVDA" in s["news_watchlist"] and "AAPL" in s["news_watchlist"] and "Nvidia" in s["news_company_names"]
    assert stat.S_IMODE(tok.stat().st_mode) == 0o600
    token = tok.read_text().strip()
    assert token.startswith("nf_") and token not in r.stdout + r.stderr
    assert "claude mcp add newsfeeder -- " in r.stdout and "newsfeeder --home" in r.stdout and " mcp" in r.stdout
    # second run: same flags change nothing, the token file is not overwritten
    r2 = setup(home, "--non-interactive", "--contact", "me@corp.com", "--enable-source", "fed_press:900", "--create-token")
    assert r2.returncode == 0 and "already exists: left alone" in r2.stdout
    assert tok.read_text().strip() == token and settings_in_db(home) == s


@needs_nf
def test_setup_custom_token_file_goes_into_mcp_command(home, tmp_path):
    f = tmp_path / "x" / "reader.token"
    r = setup(home, "--non-interactive", "--token-file", str(f), "--token-name", "reader", "--register-mcp")
    assert r.returncode == 0, r.stdout + r.stderr
    assert f.exists() and f"mcp --token-file {f}" in r.stdout


@needs_nf
@pytest.mark.parametrize("flags,message", [
    (["--contact", "not-an-email"], "not an e-mail"),
    (["--contact", "newsfeeder@example.com"], "not an e-mail"),
    (["--allow-domain", "https://a.com/x"], "bare host"),
    (["--allow-domain", "nodots"], "bare host"),
    (["--enable-source", "fed_press"], "NAME:SECONDS"),
    (["--enable-source", "fed_press:abc"], "positive number"),
    (["--enable-source", "fed_press:0"], "positive number"),
    (["--enable-source", "no_such_source:60"], "unknown source"),
    (["--watch", "bad symbol!"], "not a symbol"),
    (["--watch", "NVDA:x"], "3-60 characters"),
    (["--token-file", "/tmp/x", "--token-name", "bad name"], "bad token name"),
])
def test_setup_rejects_invalid_input_without_partial_change(home, flags, message):
    # a valid contact comes first on the command line: it must NOT be stored when a later item is invalid
    r = setup(home, "--non-interactive", "--contact", "ok@corp.com", *flags) if flags[0] != "--contact" else \
        setup(home, "--non-interactive", "--allow-domain", "www.sec.gov", *flags)
    assert r.returncode == 2 and message in r.stderr and "nothing was changed" in r.stderr
    s = settings_in_db(home)
    assert "contact" not in s and "news_allowed_domains" not in s


@needs_nf
def test_setup_interactive_via_stdin(home):
    answers = "\n".join([
        "",                                 # storage backend: skipped (stays SQLite)
        "me@corp.com",                      # contact
        "",                                 # the example menu: nothing picked
        "bad host", "www.federalreserve.gov", "",          # domains (one invalid, re-asked)
        "fed_press:900", "",                # sources
        "NVDA:Nvidia", "",                  # watch
        "",                                 # token: skipped
        "n", "n", "n",                      # start, crawl, register
    ]) + "\n"
    r = setup(home, stdin=answers)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "example, not a recommendation" in r.stdout        # the shipped examples are labelled
    assert "not a bare host name" in r.stderr
    s = settings_in_db(home)
    assert "me@corp.com" in s["contact"] and "www.federalreserve.gov" in s["news_allowed_domains"]
    assert "fed_press" in s["news_sources"] and "NVDA" in s["news_watchlist"]
    assert not (home / "secrets").exists()


@needs_nf
def test_setup_interactive_empty_answers_change_nothing(home):
    r = setup(home, stdin="")                 # immediate EOF: every question is skipped
    assert r.returncode == 0, r.stdout + r.stderr
    s = settings_in_db(home)
    assert not any(k in s for k in ("news_sources", "news_allowed_domains", "news_watchlist", "contact"))


# ---- the optional PostgreSQL backend ---------------------------------------------------------------------------
def test_install_postgres_extra_is_default_and_no_postgres_skips_it(inst_dir):
    d, stub, env, log = inst_dir
    r = sh(d / "install.sh", "--python", str(stub), env=env)
    assert r.returncode == 0 and "requirements-postgres.lock" in log.read_text() and "-e .[mcp,postgres]" in log.read_text()
    shutil.rmtree(d / ".venv")
    log.write_text("")
    r = sh(d / "install.sh", "--python", str(stub), "--with-postgres", env=env)       # accepted, same as the default
    assert r.returncode == 0 and "-e .[mcp,postgres]" in log.read_text()
    shutil.rmtree(d / ".venv")
    log.write_text("")
    r = sh(d / "install.sh", "--python", str(stub), "--no-postgres", env=env)
    calls = log.read_text()
    assert r.returncode == 0 and "requirements-postgres.lock" not in calls and "[mcp,postgres" not in calls
    assert "--no-postgres" in r.stdout and "sudo" not in r.stdout and "--no-postgres" in sh(d / "install.sh", "-h").stdout


def test_setup_help_lists_the_backend_options():
    out = sh(ROOT / "setup.sh", "-h").stdout
    for flag in ("--backend", "--pg-dsn-file", "--pg-create-database", "--db-migrate"):
        assert flag in out
    assert "--pg-timescaledb" not in out


def _backend_file(home):
    return home / "instances" / "t" / "backend.json"


@needs_nf
def test_setup_backend_sqlite_is_explicit_and_default_changes_nothing(home):
    assert setup(home, "--non-interactive").returncode == 0
    assert not _backend_file(home).exists()
    r = setup(home, "--non-interactive", "--backend", "sqlite", env={"NEWSFEEDER_DB_URL": None})
    assert r.returncode == 0 and "-> newsfeeder db use sqlite" in r.stdout and _backend_file(home).exists()
    assert setup(home, "--non-interactive", "--backend", "sqlite", env={"NEWSFEEDER_DB_URL": None}).returncode == 0


@needs_nf
@pytest.mark.parametrize("args,msg", [
    (["--backend", "mysql"], "not valid"),
    (["--backend", "sqlite", "--pg-create-database"], "need --backend postgres"),
    (["--db-migrate"], "need --backend postgres"),
    (["--backend", "postgres"], "needs --pg-dsn-file"),
    (["--backend", "postgres", "--pg-dsn-file", "/nonexistent/x.dsn"], "not a file"),
])
def test_setup_backend_validation_changes_nothing(home, args, msg):
    r = setup(home, "--non-interactive", "--watch", "NVDA", *args)
    assert r.returncode == 2 and msg in r.stderr and "nothing was changed" in r.stderr
    assert not (home / "instances").exists() and not (home / "secrets").exists()


@needs_nf
def test_setup_postgres_bad_shape_is_rejected_without_echoing_it(home, tmp_path):
    f = tmp_path / "x.dsn"
    f.write_text("hunter2-not-a-dsn\n")
    r = setup(home, "--non-interactive", "--backend", "postgres", "--pg-dsn-file", str(f))
    assert r.returncode == 2 and "hunter2" not in r.stdout + r.stderr


@needs_nf
def test_setup_postgres_unreachable_stops_before_changing_anything(home, tmp_path):
    pytest.importorskip("psycopg")
    f = tmp_path / "x.dsn"
    f.write_text("postgresql://u:hunter2@127.0.0.1:1/db?connect_timeout=2\n")
    r = setup(home, "--non-interactive", "--backend", "postgres", "--pg-dsn-file", str(f), "--watch", "NVDA")
    assert r.returncode == 1 and "cannot use that PostgreSQL connection" in r.stderr
    assert "hunter2" not in r.stdout + r.stderr
    assert not _backend_file(home).exists()
    assert not list((home / "secrets").glob("*.dsn")) if (home / "secrets").exists() else True
    assert "news_watchlist" not in settings_in_db(home)


@needs_nf
def test_setup_interactive_postgres_answer_without_a_dsn_skips(home):
    r = setup(home, stdin="postgres\n" + "\n" * 20)
    assert r.returncode == 0 and "left as it is" in r.stdout and not _backend_file(home).exists()


@needs_nf
def test_setup_interactive_postgres_password_is_never_printed(home):
    pytest.importorskip("psycopg")
    dsn = "postgresql://u:hunter2@127.0.0.1:1/db?connect_timeout=2"
    r = setup(home, stdin=f"postgres\n{dsn}\nn\nn\n" + "\n" * 20)
    assert r.returncode == 1 and "hunter2" not in r.stdout + r.stderr


@needs_nf
def test_setup_postgres_full_flow(home, tmp_path):
    """Against a real local PostgreSQL (NEWSFEEDER_TEST_PG_DSN): choose, test, switch, migrate, re-run."""
    dsn = os.environ.get("NEWSFEEDER_TEST_PG_DSN", "").strip()
    if not dsn:
        pytest.skip("set NEWSFEEDER_TEST_PG_DSN to a local PostgreSQL")
    psycopg = pytest.importorskip("psycopg")
    inst = f"nfs{os.getpid()}"
    f = tmp_path / "pg.dsn"
    f.write_text(dsn + "\n")
    base = ("--non-interactive", "--instance", inst, "--backend", "postgres", "--pg-dsn-file", str(f))

    def run(*a, sqlite=False):
        e = {"NEWSFEEDER_BIN": str(NF_BIN), "HOME": str(home.parent)}
        if not sqlite:
            e["NEWSFEEDER_DB_URL"] = None                        # after the switch the real resolution applies, no forced SQLite
        return sh(ROOT / "setup.sh", "--home", str(home), *a, env=e)
    try:
        assert run("--non-interactive", "--instance", inst, "--watch", "NVDA", sqlite=True).returncode == 0
        r = run(*base, "--db-migrate")
        assert r.returncode == 0, r.stdout + r.stderr
        assert "backend: postgres (from backend.json)" in r.stdout and "count verified" in r.stdout
        assert stat.S_IMODE((home / "secrets" / f"postgres-{inst}.dsn").stat().st_mode) == 0o600
        out = subprocess.run([str(NF_BIN), "--home", str(home), "--instance", inst, "watch", "list"],
                             env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True).stdout
        assert "NVDA" in out
        assert run(*base).returncode == 0
        assert run("--non-interactive", "--instance", inst, "--backend", "sqlite").returncode == 0
    finally:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"DROP SCHEMA IF EXISTS newsfeeder_{inst} CASCADE")


# ---- selectable example sources (--enable-sources, --allow-source-domains, the numbered menu) -------------------
def test_setup_help_lists_the_source_selection_options():
    out = sh(ROOT / "setup.sh", "-h").stdout
    assert "--enable-sources" in out and "--allow-source-domains" in out


@needs_nf
def test_setup_enable_sources_by_name_number_and_range_with_hosts(home):
    out = subprocess.run([str(NF_BIN), "--home", str(home), "sources", "examples"], capture_output=True, text=True).stdout
    names = [l.split("\t")[0] for l in out.splitlines() if l and not l.startswith("#")]
    n = names.index("sec_press") + 1
    r = setup(home, "--non-interactive", "--backend", "sqlite", "--enable-sources", f"fed_monetary,{n}-{n}:900",
              "--allow-source-domains")
    assert r.returncode == 0, r.stdout + r.stderr
    s = settings_in_db(home)
    assert all(x in s["news_sources"] for x in ("fed_monetary", "sec_press")) and "900" in s["news_sources"]
    assert "www.federalreserve.gov" in s["news_allowed_domains"] and "www.sec.gov" in s["news_allowed_domains"]


@needs_nf
def test_setup_enable_sources_without_allow_flag_allows_no_host(home):
    r = setup(home, "--non-interactive", "--backend", "sqlite", "--enable-sources", "fed_monetary:900")
    assert r.returncode == 0, r.stdout + r.stderr
    s = settings_in_db(home)
    assert "fed_monetary" in s["news_sources"] and "news_allowed_domains" not in s


@needs_nf
def test_setup_enable_sources_all_skips_the_ones_that_need_a_key_or_url(home):
    r = setup(home, "--non-interactive", "--backend", "sqlite", "--enable-sources", "all:1800", "--allow-source-domains")
    assert r.returncode == 0, r.stdout + r.stderr
    s = settings_in_db(home)
    assert "bls_cpi" in s["news_sources"] and "finnhub" not in s["news_sources"] and "company_ir" not in s["news_sources"]
    assert "finnhub.io" not in s["news_allowed_domains"]


@needs_nf
@pytest.mark.parametrize("pick, message", [
    ("nope:900", "no example source named"), ("99:900", "no example number"), ("fed_monetary", "LIST:SECONDS"),
    ("fed_monetary:0", "positive"), ("fed_monetary:abc", "positive number"), ("5-2:900", "bad range"),
])
def test_setup_enable_sources_bad_item_changes_nothing(home, pick, message):
    r = setup(home, "--non-interactive", "--backend", "sqlite", "--enable-sources", pick)
    assert r.returncode == 2 and message in r.stderr and "nothing was changed" in r.stderr
    assert settings_in_db(home) == {} and not (home / "instances" / "t" / "backend.json").exists()


@needs_nf
def test_setup_interactive_menu_picks_sources_asks_the_interval_and_the_hosts(home):
    answers = "\n".join([
        "",                                 # storage backend: skipped
        "me@corp.com",                      # contact
        "nope", "sec_press,fed_monetary",   # menu: one invalid pick (re-asked), then a valid one
        "soon", "900",                      # interval: invalid, re-asked
        "y",                                # also allow the hosts
        "", "",                             # extra domains, extra NAME:SECONDS: none
        "",                                 # watch: none
        "",                                 # token: skipped
        "n", "n", "n",                      # start, crawl, register
    ]) + "\n"
    r = setup(home, stdin=answers)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "example, not a recommendation" in r.stdout and " 1) " in r.stdout        # the numbered menu, labelled
    assert "no example source named" in r.stderr and "NAME:SECONDS" in r.stderr
    assert "www.sec.gov" in r.stdout                                                  # the hosts are shown before they are allowed
    s = settings_in_db(home)
    assert "sec_press" in s["news_sources"] and "fed_monetary" in s["news_sources"] and "900" in s["news_sources"]
    assert "www.sec.gov" in s["news_allowed_domains"] and "www.federalreserve.gov" in s["news_allowed_domains"]


@needs_nf
def test_setup_interactive_menu_empty_pick_enables_nothing(home):
    answers = "\n".join(["", "", "", "", "", "", "", "", "", ""]) + "\n"
    r = setup(home, stdin=answers)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "news_sources" not in settings_in_db(home)
