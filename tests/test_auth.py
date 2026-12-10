"""The token store: shape, scopes, expiry, rotation grace, revocation, audit without secrets."""
from datetime import timedelta

import pytest

from newsfeeder.auth import AuthStore
from newsfeeder.clock import FakeClock
from newsfeeder.errors import AuthError

pytestmark = pytest.mark.unit


@pytest.fixture
def env(tmp_path):
    clock = FakeClock()
    return clock, AuthStore(tmp_path / "a.db", clock)


def test_create_verify_and_audit_never_holds_the_secret(env):
    clock, a = env
    _, token = a.create("analyst", ttl="30d")
    assert token.startswith("nf_")
    assert a.verify(token, "read:untrusted").name == "analyst"
    assert token.split("_")[2] not in " ".join(r.detail for r in a.audit())


def test_unknown_scope_and_bad_name_and_long_ttl_refused(env):
    _, a = env
    for kwargs in ({"name": "x", "scopes": ["admin"]}, {"name": "Bad Name"}, {"name": "x", "ttl": "200d"}, {"name": "x", "ttl": "0d"}):
        with pytest.raises(AuthError):
            a.create(**{"ttl": "30d", **kwargs})


def test_wrong_secret_scope_expiry_revoke(env):
    clock, a = env
    _, token = a.create("a", ["read"], ttl="1d")
    with pytest.raises(AuthError, match="missing scope"):
        a.verify(token, "read:untrusted")
    with pytest.raises(AuthError, match="invalid"):
        a.verify(token[:-1] + ("0" if token[-1] != "0" else "1"))
    with pytest.raises(AuthError, match="invalid"):
        a.verify("tk_agent_" + token[3:])                             # another system's token shape is not ours
    clock.advance(days=2)
    with pytest.raises(AuthError, match="expired"):
        a.verify(token)
    _, t2 = a.create("b", ttl="30d")
    a.revoke("b")
    with pytest.raises(AuthError, match="revoked"):
        a.verify(t2)


def test_rotate_with_grace(env):
    clock, a = env
    _, old = a.create("a", ttl="30d")
    _, new = a.rotate("a", timedelta(hours=1))
    assert a.verify(new).name == "a" and a.verify(old).name == "a"
    clock.advance(hours=2)
    with pytest.raises(AuthError):
        a.verify(old)
    with pytest.raises(AuthError, match="grace too long"):
        a.rotate("a", timedelta(days=3))


def test_create_deliver_runs_before_commit_and_failure_rolls_back(env):
    _, a = env
    seen = []
    _, token = a.create("one", ttl="30d", deliver=seen.append)
    assert seen == [token] and a.verify(token, "read:untrusted").name == "one"

    def boom(_token):
        raise OSError("disk full")
    with pytest.raises(OSError):
        a.create("two", ttl="30d", deliver=boom)
    assert [t.name for t in a.list()] == ["one"]
    assert all("two" not in r.detail and r.name != "two" for r in a.audit() if r.event == "create")
    a.create("two", ttl="30d")                      # the name is still free


def test_create_requires_ttl_no_library_default(env):
    _, a = env
    with pytest.raises(TypeError):
        a.create("x")
    with pytest.raises(AuthError):
        a.create("x", ttl=None)
    assert not hasattr(__import__("newsfeeder.auth", fromlist=["x"]), "DEFAULT_TTL")


def test_ttl_none_says_ttl_is_required(env):
    _, a = env
    with pytest.raises(AuthError, match="ttl is required"):
        a.create("x", ttl=None)
