"""Layer 1: the token CLI contract on EVERY service (create, rotate, audit, --file path hygiene).

Names use the pattern `<user>.<service>`. Secrets are read only from the files the services wrote; nothing is printed."""
import itertools
import json
import os
import re
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import harness as H

pytestmark = pytest.mark.interfaces
_n = itertools.count(1)

# REAL FINDINGS: `--ttl` is optional (default 30d) on these four, while the v2.1 convention (and Registrar-Hub, Predictor) require it.
TTL_OPTIONAL = {"datafeeder", "newsfeeder", "eventhub", "screener", "desk"}


def gap(svc, r, what):
    """Every service must refuse `..` and symlinked ancestors in --file (fixed in all repos since the first run; a regression now FAILS)."""
    assert r.rc != 0, f"{svc.name} accepts {what}"


def test_create_refuses_symlink_as_the_file_itself(svc, tmp_path):
    real = Path(os.path.realpath(tmp_path))
    (real / "victim").write_text("keep\n")
    (real / "ln.tok").symlink_to(real / "victim")
    r = svc.token("create", uname(svc), "--ttl", "1d", "--file", str(real / "ln.tok"))
    assert r.rc != 0
    assert (real / "victim").read_text() == "keep\n"


def uname(svc):
    return f"u{next(_n)}.{svc.spec.suffix}"


def accepted(svc, path) -> bool:
    r = H.Http(svc.base).get(svc.spec.read_route, path)
    return r.status not in (401, 403)


def secret_of(path) -> str:
    return Path(path).read_text().strip()


def test_create_requires_ttl(svc):
    name = uname(svc)
    path = svc.new_token_path("nottl")
    r = svc.token("create", name, "--file", str(path))
    if r.rc == 0:
        if svc.name in TTL_OPTIONAL:
            pytest.xfail(f"REAL FINDING: {svc.name} `tokens create` without --ttl succeeds (default TTL) but the token convention requires --ttl")
        pytest.fail("create without --ttl succeeded")
    assert not path.exists()


def test_create_file_mode_and_no_secret_printed(svc, world):
    name = uname(svc)
    path = svc.new_token_path("c")
    r = svc.token("create", name, "--ttl", "1d", "--file", str(path))
    assert r.rc == 0, H.scrub(r.err or r.out)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    secret = secret_of(path)
    assert secret and secret not in r.out and secret not in r.err
    assert accepted(svc, path)


def test_create_refuses_file_through_symlinked_ancestor(svc, tmp_path):
    real = Path(os.path.realpath(tmp_path)) / "real"
    real.mkdir()
    link = Path(os.path.realpath(tmp_path)) / "link"
    link.symlink_to(real)
    target = link / "t.tok"
    r = svc.token("create", uname(svc), "--ttl", "1d", "--file", str(target))
    gap(svc, r, "symlinked ancestor of --file (create)")
    assert not (real / "t.tok").exists()


def test_create_refuses_dotdot_in_file_path(svc, tmp_path):
    base = Path(os.path.realpath(tmp_path))
    (base / "d").mkdir()
    target = str(base / "d" / ".." / "t.tok")
    r = svc.token("create", uname(svc), "--ttl", "1d", "--file", target)
    gap(svc, r, "`..` in --file (create)")
    assert not (base / "t.tok").exists()


def test_create_never_overwrites_a_file(svc):
    path = svc.new_token_path("ow")
    path.write_text("keep\n")
    r = svc.token("create", uname(svc), "--ttl", "1d", "--file", str(path))
    assert r.rc != 0
    assert path.read_text() == "keep\n"


def test_rotate_new_file_works_and_old_survives_grace(svc):
    name = uname(svc)
    old = svc.make_token(name)
    new = svc.new_token_path("rot")
    r = svc.token("rotate", name, "--grace", "1h", "--file", str(new))
    assert r.rc == 0, H.scrub(r.err or r.out)
    assert stat.S_IMODE(new.stat().st_mode) == 0o600
    assert secret_of(new) not in r.out + r.err and secret_of(old) not in r.out + r.err
    assert secret_of(new) != secret_of(old)
    assert accepted(svc, new)
    assert accepted(svc, old), "the old secret must work inside its grace"


def test_rotate_with_zero_grace_ends_the_old_secret(svc):
    name = uname(svc)
    old = svc.make_token(name)
    new = svc.new_token_path("rot0")
    r = svc.token("rotate", name, "--grace", "0m", "--file", str(new))
    if r.rc != 0:
        pytest.skip(f"{svc.name}: `--grace 0m` is refused ({H.scrub(r.err or r.out).strip()[:80]}); grace 0 not supported there")
    assert accepted(svc, new)
    assert not accepted(svc, old), "the old secret still works after grace 0"


def test_rotate_refuses_symlinked_ancestor_and_keeps_token(svc, tmp_path):
    name = uname(svc)
    old = svc.make_token(name)
    real = Path(os.path.realpath(tmp_path)) / "r2"
    real.mkdir()
    link = Path(os.path.realpath(tmp_path)) / "l2"
    link.symlink_to(real)
    r = svc.token("rotate", name, "--grace", "1h", "--file", str(link / "n.tok"))
    gap(svc, r, "symlinked ancestor of --file (rotate)")
    assert not (real / "n.tok").exists()
    assert accepted(svc, old)


def test_audit_user_json_lists_tokens_without_secrets(svc):
    user = f"au{next(_n)}"
    name = f"{user}.{svc.spec.suffix}"
    path = svc.make_token(name, ttl="1d")
    r = svc.token("audit", "--user", user, "--json")
    assert r.rc == 0, H.scrub(r.err)
    rows = json.loads(r.out)
    assert isinstance(rows, list)
    if not rows:
        pytest.fail("audit lists no token of the user")
    assert any(row.get("name") == name for row in rows), rows
    secret = secret_of(path)
    assert secret not in r.out and secret not in r.err
    assert not re.search(r"\b[0-9a-f]{64}\b", r.out), "a hash-like value appears in the audit output"
    for row in rows:
        for key in ("name", "status"):
            assert key in row


def test_audit_expiry_matches_the_ttl(svc):
    user = f"ex{next(_n)}"
    name = f"{user}.{svc.spec.suffix}"
    svc.make_token(name, ttl="1d")
    rows = [r for r in json.loads(svc.token("audit", "--user", user, "--json").out) if r.get("name") == name]
    assert rows, "audit returned no row"
    raw = rows[0].get("expires") or rows[0].get("expires_at")
    exp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if exp.tzinfo is None:
        exp = exp.replace(tzinfo=timezone.utc)
    delta = exp - datetime.now(timezone.utc)
    assert timedelta(hours=23, minutes=50) < delta < timedelta(hours=24, minutes=5), f"{svc.name} audit expiry {raw} is {delta} from now for --ttl 1d"


@pytest.mark.slow
def test_old_secret_stops_working_after_a_one_minute_grace(world):
    """Grace 0 is refused by every service (smallest grace is 1m), so the end of the grace is checked with 1m on all seven at once (~65 s)."""
    import time
    from conftest import H as _H  # noqa: F401
    rows = []
    for name in _H.SERVICE_ORDER:
        if name in world.failed:
            continue
        svc = world.c[name]
        tname = uname(svc)
        old = svc.make_token(tname)
        new = svc.new_token_path("g1m")
        r = svc.token("rotate", tname, "--grace", "1m", "--file", str(new))
        assert r.rc == 0, f"{name}: {H.scrub(r.err or r.out)}"
        assert accepted(svc, old)
        rows.append((svc, old, new))
    time.sleep(66)
    for svc, old, new in rows:
        assert accepted(svc, new), svc.name
        assert not accepted(svc, old), f"{svc.name}: the old secret still works after its 1m grace"
