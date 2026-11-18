"""The feeder is standalone: nothing imports the trading system, and news.db stays compatible with its snapshots."""
import ast
import sqlite3
from pathlib import Path

import pytest

from newsfeeder.clock import FakeClock
from newsfeeder.store import NewsStore

pytestmark = pytest.mark.unit
SRC = Path(__file__).resolve().parents[1] / "src" / "newsfeeder"
# What trading's backup.verify_news_snapshot requires of a news database (copied from its NEWS_TABLES).
TRADING_NEWS_TABLES = ("items", "item_tickers", "facts", "items_fts", "source_health")


def test_no_module_imports_the_trading_system():
    offenders = []
    for path in SRC.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            offenders += [f"{path.name}: {n}" for n in names if n.split(".")[0] in ("trading", "ledger")]
    assert offenders == []


def test_no_scoring_or_price_code_in_the_package():
    modules = {p.stem for p in SRC.glob("*.py")}
    assert not modules & {"series", "collector", "providers", "reader", "signals", "charts"}


def test_news_db_passes_the_trading_snapshot_checks(tmp_path):
    path = tmp_path / "news.db"
    store = NewsStore(path, FakeClock())
    item_id, _ = store.add_item(source="s", url="https://e.test/a", title="t", body="b", published_at=None,
                                published_tz=None, fetched_at=FakeClock().now())
    store.add_tickers(item_id, [("AAPL", "manual", 1.0)])
    store.set_setting("k", {"v": 1}, actor="t", reason="t")
    store.close()
    db = sqlite3.connect(path)
    try:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        names = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert all(t in names for t in TRADING_NEWS_TABLES)
        assert db.execute("SELECT count(*) FROM items_fts").fetchone()[0] == 1
    finally:
        db.close()


def test_settings_are_in_news_db_with_history(tmp_path):
    store = NewsStore(tmp_path / "news.db", FakeClock())
    assert store.get_setting("x", "d") == "d"
    assert store.set_setting("x", [1], actor="a", reason="r") is True
    assert store.set_setting("x", [1], actor="a", reason="r") is False        # no change, no history row
    assert store.set_setting("x", [2], actor="a", reason="r") is True
    assert store.get_setting("x") == [2]
    assert store.db.execute("SELECT count(*) FROM settings_history").fetchone()[0] == 2
    with pytest.raises(ValueError):
        store.set_setting("x", 1, actor="", reason="r")
    store.close()


def test_no_token_shaped_secret_in_tracked_files():
    import re
    import subprocess
    root = SRC.parents[1]
    pattern = re.compile(r"nf_[0-9a-f]{16}_[0-9a-f]{64}")
    files = subprocess.run(["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True).stdout.split(b"\0")
    hits = []
    for name in filter(None, files):
        p = root / name.decode()
        if p.is_file() and pattern.search(p.read_bytes().decode("utf-8", "ignore")):
            hits.append(name.decode())     # file name only: never print the match
    assert hits == []
