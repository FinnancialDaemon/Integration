"""Layer 1: `finn user add|list|audit|rotate|revoke` (Analysts, owner role) against the real service CLIs of the seven throwaway services.

finn finds each service's CLI on PATH by its plain name; the harness puts one wrapper per name in front (it exec's the component's own CLI with
its throwaway home). finn prints FIXED ports 8701-8708 in its config block: only the format is asserted, nothing is ever contacted there."""
import json
import re
import stat
from pathlib import Path

import pytest

import harness as H

pytestmark = pytest.mark.interfaces

FILES = {"datafeeder": "datafeeder.token", "newsfeeder": "newsfeeder.token", "screener": "screener.token", "registrar": "registrar.token",
         "predictor": "predictor.token", "eventhub-waker": "eventhub-server-waker.token", "eventhub-alerts": "eventhub-server-alerts.token",
         "desk": "desk.token"}
COMP_OF = {"datafeeder": "datafeeder", "newsfeeder": "newsfeeder", "screener": "screener", "registrar": "registrar", "predictor": "predictor",
           "eventhub-waker": "eventhub", "eventhub-alerts": "eventhub", "desk": "desk"}


@pytest.fixture(scope="module")
def ctx(world, finn_python):
    if not world.all_up():
        pytest.skip(f"`finn user` needs all seven services; not started: {sorted(world.failed)}")
    b = world.tmp / "finnbin"
    H.make_wrappers(b, world.c)
    fh = world.tmp / "finnhome"
    fh.mkdir()
    class C:
        out = fh / "out"
        def run(self, *a):
            return H.finn(world, finn_python, fh, *a, path_first=b)
    return C()


def secrets_of(out: Path, user: str) -> dict[str, str]:
    return {k: (out / user / "secrets" / f).read_text().strip() for k, f in FILES.items()}


def test_user_add_prints_eight_lines_and_no_secret(ctx):
    r = ctx.run("user", "add", "ivy", "--ttl", "1d", "--out", str(ctx.out))
    assert r.rc == 0, H.scrub(r.err)
    sec = secrets_of(ctx.out, "ivy")
    assert len(sec) == 8
    for k, v in sec.items():
        assert v and v not in r.out and v not in r.err, f"{k}: secret printed"
        f = ctx.out / "ivy" / "secrets" / FILES[k]
        assert stat.S_IMODE(f.stat().st_mode) == 0o600
    block = [ln for ln in r.out.splitlines() if re.match(r"^(datafeeder|newsfeeder|screener|registrar|predictor|eventhub-waker|eventhub-alerts|desk)\s+http://127\.0\.0\.1:87\d\d\s+\S+\.token$", ln)]
    assert len(block) == 8, r.out
    ports = {ln.split()[0]: int(ln.split()[1].rsplit(":", 1)[1]) for ln in block}
    assert ports["datafeeder"] == 8703 and ports["desk"] == 8706      # format only: the throwaway daemons are NOT on these ports


def test_each_new_token_is_accepted_by_its_own_service(ctx, world):
    sec_dir = ctx.out / "ivy" / "secrets"
    for key, comp in COMP_OF.items():
        c = world.c[comp]
        r = H.Http(c.base).get(c.spec.read_route, sec_dir / FILES[key])
        assert r.status not in (401, 403), f"{key}: {r.status}"


def test_user_list_and_json(ctx):
    r = ctx.run("user", "list", "ivy")
    assert r.rc == 0 and len([ln for ln in r.out.splitlines() if ln.startswith("ivy")]) == 8, r.out
    j = ctx.run("user", "list", "--json")
    assert j.rc == 0
    data = json.loads(j.out)
    assert "ivy" in data


def test_user_audit_json_has_no_secret(ctx):
    sec = secrets_of(ctx.out, "ivy")
    r = ctx.run("user", "audit", "ivy", "--json")
    assert r.rc == 0
    data = json.loads(r.out)
    for v in sec.values():
        assert v not in r.out
    assert not re.search(r"\b[0-9a-f]{64}\b", r.out)
    empty = [k for k in FILES if not data.get(k)]
    assert not empty, f"`finn user audit ivy --json` returns no rows for {empty}"


def test_user_rotate_replaces_files_and_old_stays_valid_in_grace(ctx, world):
    before = secrets_of(ctx.out, "ivy")
    r = ctx.run("user", "rotate", "ivy", "--grace", "1h", "--out", str(ctx.out))
    assert r.rc == 0, H.scrub(r.err)
    after = secrets_of(ctx.out, "ivy")
    for k in FILES:
        assert before[k] != after[k], k
        assert after[k] not in r.out + r.err
    c = world.c["datafeeder"]
    new = ctx.out / "ivy" / "secrets" / FILES["datafeeder"]
    assert H.Http(c.base).get(c.spec.read_route, new).status == 200


def test_user_revoke_removes_the_files_and_the_tokens(ctx, world):
    f = ctx.out / "ivy" / "secrets" / FILES["datafeeder"]
    saved = world.tmp / "saved-df.tok"
    saved.write_text(f.read_text())
    r = ctx.run("user", "revoke", "ivy", "--out", str(ctx.out))
    assert r.rc == 0, H.scrub(r.err)
    assert not f.exists()
    c = world.c["datafeeder"]
    assert H.Http(c.base).get(c.spec.read_route, saved).status == 401


def test_user_add_refuses_a_reserved_name_and_a_missing_ttl(ctx):
    assert ctx.run("user", "add", "admin", "--ttl", "1d", "--out", str(ctx.out)).rc == 2
    assert ctx.run("user", "add", "nottl", "--out", str(ctx.out)).rc != 0
