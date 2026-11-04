"""Instance layout, ports and the environment overrides trading uses to call the feeder."""
import pytest

from newsfeeder import config
from newsfeeder.errors import ConfigError

pytestmark = pytest.mark.unit


def test_defaults_and_layout(tmp_path):
    inst = config.get_instance("paper", tmp_path)
    assert inst.news_db == tmp_path / "instances" / "paper" / "news.db"
    assert inst.auth_db.name == "newsfeeder-auth.db"             # never collides with a trading home's auth.db
    assert inst.secrets_dir == tmp_path / "secrets"
    assert inst.port == 8701 and config.get_instance("live", tmp_path).port == 8801
    assert config.get_instance(None, tmp_path).name == "default"


def test_env_and_flag_overrides(monkeypatch, tmp_path):
    monkeypatch.setenv("NEWSFEEDER_HOME", str(tmp_path / "h"))
    monkeypatch.setenv("NEWSFEEDER_INSTANCE", "live")
    monkeypatch.setenv("NEWSFEEDER_PORT", "9123")
    inst = config.get_instance()
    assert inst.home == tmp_path / "h" and inst.name == "live" and inst.port == 9123
    assert config.get_instance(port=9999).port == 9999
    monkeypatch.setenv("NEWSFEEDER_PORT", "x")
    with pytest.raises(ConfigError):
        config.get_instance().port


def test_bad_instance_name_is_refused(tmp_path):
    with pytest.raises(ConfigError):
        config.get_instance("../evil", tmp_path)
