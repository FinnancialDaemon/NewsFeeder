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
    _, token = a.create("analyst")
    assert token.startswith("nf_")
    assert a.verify(token, "read:untrusted").name == "analyst"
    assert token.split("_")[2] not in " ".join(r.detail for r in a.audit())


def test_unknown_scope_and_bad_name_and_long_ttl_refused(env):
    _, a = env
    for kwargs in ({"name": "x", "scopes": ["admin"]}, {"name": "Bad Name"}, {"name": "x", "ttl": "200d"}, {"name": "x", "ttl": "0d"}):
        with pytest.raises(AuthError):
            a.create(**kwargs)


def test_wrong_secret_scope_expiry_revoke(env):
    clock, a = env
    _, token = a.create("a", ["read"], "1d")
    with pytest.raises(AuthError, match="missing scope"):
        a.verify(token, "read:untrusted")
    with pytest.raises(AuthError, match="invalid"):
        a.verify(token[:-1] + ("0" if token[-1] != "0" else "1"))
    with pytest.raises(AuthError, match="invalid"):
        a.verify("tk_agent_" + token[3:])                             # another system's token shape is not ours
    clock.advance(days=2)
    with pytest.raises(AuthError, match="expired"):
        a.verify(token)
    _, t2 = a.create("b")
    a.revoke("b")
    with pytest.raises(AuthError, match="revoked"):
        a.verify(t2)


def test_rotate_with_grace(env):
    clock, a = env
    _, old = a.create("a")
    _, new = a.rotate("a", timedelta(hours=1))
    assert a.verify(new).name == "a" and a.verify(old).name == "a"
    clock.advance(hours=2)
    with pytest.raises(AuthError):
        a.verify(old)
    with pytest.raises(AuthError, match="grace too long"):
        a.rotate("a", timedelta(days=3))
