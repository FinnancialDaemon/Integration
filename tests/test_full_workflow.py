"""Layer 4: the whole system as an operator runs it (Server throwaway daemons + a Workstation-side finn in a throwaway FINN_HOME).

`finn user add` makes the eight tokens; its printed config block builds the Workstation's config.json and secrets; a private EventHub
instance `local` plays the Workstation hub; finn reads, submits (with its own consent mechanism), polls, rotates, revokes.
The Desk's run job (needs a model host) cannot run: the one state change it would make (a submission reaching a final state) is applied
by SQL on the throwaway database and labelled as such. All owner numbers are TEST values (README)."""
import dataclasses
import json
import re
import shutil
import sqlite3
import stat
import subprocess
import time
from pathlib import Path

import pytest

import harness as H

pytestmark = [pytest.mark.full_workflow, pytest.mark.slow]

FILES = {"datafeeder": "datafeeder.token", "newsfeeder": "newsfeeder.token", "screener": "screener.token", "registrar": "registrar.token",
         "predictor": "predictor.token", "eventhub-waker": "eventhub-server-waker.token", "eventhub-alerts": "eventhub-server-alerts.token",
         "desk": "desk.token"}
BASE_OF = {"datafeeder": "datafeeder", "newsfeeder": "newsfeeder", "screener": "screener", "registrar": "registrar", "predictor": "predictor",
           "eventhub-waker": "eventhub", "eventhub-alerts": "eventhub", "desk": "desk"}
USER = "olive"


class Op:
    """The operator's context: owner shell (finn user ...) and the Workstation FINN_HOME."""

    def __init__(self, world, python):
        self.w, self.py = world, python
        self.bin = world.tmp / "opbin"
        H.make_wrappers(self.bin, world.c)
        self.owner_home = world.tmp / "owner_finn"
        self.owner_home.mkdir()
        self.out = world.tmp / "userout"
        self.fh = world.tmp / "ws_finn"            # the Workstation's FINN_HOME
        (self.fh / "secrets").mkdir(parents=True)
        self.hub = None
        self.log: dict = {}

    def owner(self, *a):
        return H.finn(self.w, self.py, self.owner_home, *a, path_first=self.bin, role="owner")

    def finn(self, *a, role="operator", home=None):
        return H.finn(self.w, self.py, home or self.fh, *a, role=role)

    def secrets(self):
        d = self.out / USER / "secrets"
        return {k: d / f for k, f in FILES.items()}

    def install_config(self):
        bases = {BASE_OF[k]: self.w.c[BASE_OF[k]].base for k in FILES}
        bases["localhub"] = self.hub.base
        (self.fh / "config.json").write_text(json.dumps({"bases": bases}))
        for k, src in self.secrets().items():
            if k in ("eventhub-alerts",):
                continue
            name = "eventhub" if k == "eventhub-waker" else k
            dst = self.fh / "secrets" / f"{name}.token"
            shutil.copyfile(src, dst)
            dst.chmod(0o600)


@pytest.fixture(scope="module")
def op(world_wf, chain, finn_python):
    if not world_wf.all_up():
        pytest.skip(f"not started: {sorted(world_wf.failed)}")
    o = Op(world_wf, finn_python)
    spec = dataclasses.replace(H.COMPONENTS["eventhub"], name="eventhub-local", pre=("--instance", "local"))
    hub = H.Comp(spec, world_wf.tmp)
    for k, keys in (("submission_result", "submission_id,state,thesis_id"),):
        r = hub.cli("kinds", "add", k, "--keys", keys, "--sources", "finn", "--note", "integration test")
        assert r.rc == 0, r.err
    hub.start()
    o.hub = hub
    hub_tok = hub.make_token("finn.pub", scopes="publish", extra=("--source", "finn"))
    o.hub_token = hub_tok
    yield o
    hub.stop()


READ = {"datafeeder": ["/v1/symbols", {}], "newsfeeder": ["/v1/news", {}], "screener": ["/v1/ideas", {"limit": "200"}],
        "registrar": ["/v1/theses", {"limit": "200"}], "predictor": ["/v1/scores", {"limit": "200"}], "eventhub": ["/v1/events", {"limit": "1"}],
        "desk": ["/v1/submissions/none", {}]}


def finn_reads(op, home=None) -> dict:
    """finn's own client (Config + Server) over the Workstation's config.json and secrets files: {service: [status, counts]} or {service: 'error: ...'}."""
    code = ("import json,sys\nfrom finn.config import Config\nfrom finn.client import Server\nfrom finn.errors import FinnError\n"
            "s=Server(Config(sys.argv[1]))\nout={}\nfor k,(p,q) in json.loads(sys.argv[2]).items():\n"
            " try:\n  st,b=s.get(k,p,q)\n  out[k]=[st,{n:len(b.get(n,[])) for n in ('ideas','theses','scores','symbols')}]\n"
            " except FinnError as e:\n  out[k]='error: '+str(e)[:80]\nprint(json.dumps(out))\n")
    fh = home or op.fh
    env = H.base_env(fh)
    env["FINN_HOME"] = str(fh)
    p = subprocess.run([str(op.py), "-c", code, str(fh), json.dumps(READ)], capture_output=True, text=True, env=env, cwd=str(fh), timeout=90)
    assert p.returncode == 0, H.scrub(p.stderr)[-300:]
    return json.loads(p.stdout.splitlines()[-1])


def accepted(world, comp, path) -> bool:
    c = world.c[comp]
    return H.Http(c.base).get(c.spec.read_route, path).status not in (401, 403)


def count_submissions(world) -> int:
    out = world.pg.psql("SELECT count(*) FROM submission", db="desk")
    return int(next(t for t in out.split() if t.isdigit()))


def w7(op):
    return sqlite3.connect(op.fh / "w7.db")


def test_1_user_add_creates_eight_tokens_and_the_config_block(op, world_wf):
    r = op.owner("user", "add", USER, "--ttl", "1d", "--out", str(op.out))
    assert r.rc == 0, H.scrub(r.err)
    lines = [ln for ln in r.out.splitlines() if re.match(r"^(datafeeder|newsfeeder|screener|registrar|predictor|eventhub-waker|eventhub-alerts|desk)\s+http://127\.0\.0\.1:87\d\d\s+/", ln)]
    assert len(lines) == 8
    printed = {ln.split()[0]: Path(ln.split()[2]) for ln in lines}
    assert printed == op.secrets()
    for k, f in printed.items():
        assert stat.S_IMODE(f.stat().st_mode) == 0o600 and f.read_text().strip() not in r.out
        assert accepted(world_wf, BASE_OF[k], f), k
    assert sorted(p.name for p in (op.out / USER / "secrets").iterdir()) == sorted(FILES.values())
    op.install_config()                                  # config.json (bases: throwaway ports) and secrets/<service>.token from the printed files
    shutil.copyfile(op.hub_token, op.fh / "secrets" / "localhub.token")
    (op.fh / "secrets" / "localhub.token").chmod(0o600)
    shutil.copyfile(op.hub_token, op.fh / "secrets" / "localhub-publish.token")
    (op.fh / "secrets" / "localhub-publish.token").chmod(0o600)


def test_2_finn_reads_datafeeder_screener_hub_predictor(op, chain):
    got = finn_reads(op)
    for k in ("datafeeder", "newsfeeder", "screener", "registrar", "predictor", "eventhub"):
        assert isinstance(got[k], list) and got[k][0] == 200, (k, got[k])
    assert got["desk"][0] == 404                      # an unknown submission id: the intake's documented answer
    assert got["registrar"][1]["theses"] == 12 and got["predictor"][1]["scores"] == 12 and got["datafeeder"][1]["symbols"] == 7
    assert got["screener"][1]["ideas"] == 36


def test_3_private_hub_takes_finn_events_and_the_server_hubs_are_refused(op, world_wf):
    code = ("import sys\nfrom finn.config import Config\nfrom finn.localhub import LocalHub\n"
            "print(LocalHub(Config(sys.argv[1])).publish({'kind':'submission_result','subject':'A001','ref':'submission:probe','event_time':'2026-12-08T12:00:00Z',"
            "'payload':{'submission_id':'probe','state':'approved'}}))\n")
    env = H.base_env(op.fh); env["FINN_HOME"] = str(op.fh)
    p = subprocess.run([str(op.py), "-c", code, str(op.fh)], capture_output=True, text=True, env=env, cwd=str(op.fh))
    assert p.returncode == 0 and p.stdout.strip().startswith("2"), H.scrub(p.stderr)[-300:]
    rd = op.hub.make_token("finn.read", scopes="read")
    ev = H.Http(op.hub.base).get("/v1/events?kind=submission_result", rd).json()["events"]
    assert ev and ev[0]["source"] == "finn"
    # the Server hub ports are refused as write targets BEFORE any connection (finn's guard), for the public and the second instance
    for port in (8704, 8804):
        bad = world_wf.tmp / f"ws_bad_{port}"
        (bad / "secrets").mkdir(parents=True)
        cfg = json.loads((op.fh / "config.json").read_text())
        cfg["bases"]["localhub"] = f"http://127.0.0.1:{port}"
        (bad / "config.json").write_text(json.dumps(cfg))
        for f in (op.fh / "secrets").iterdir():
            shutil.copyfile(f, bad / "secrets" / f.name)
            (bad / "secrets" / f.name).chmod(0o600)
        r = op.finn("submissions", "poll", home=bad)
        assert r.rc != 0 and "never the Server's hub" in r.err, (port, r.err)


def test_4_submit_needs_consent_then_counts_against_the_quota(op, world_wf):
    desk = world_wf.comp("desk")
    assert desk.cli("settings", "set", "submissions_enabled", "true").rc == 0       # admission passes with the TEST quota and zero-cost dry run
    desk.stop(); desk.start()                                                         # the intake reads settings at start
    r = op.finn("submit", "A001", "--said", "please look at A001")
    out = json.loads(r.out)
    assert out["consent_required"] is True and r.rc == 1
    nrows = lambda t: (sqlite3.connect(op.fh / "w7.db").execute(f"select count(*) from {t}").fetchone()[0]) if (op.fh / "w7.db").exists() else 0  # noqa: E731
    assert nrows("consents") == 0, "nothing is recorded or sent before the consent"
    assert count_submissions(world_wf) == 0
    r = op.finn("submit", "A001", "--said", "please look at A001", "--consent", "yes")
    assert r.rc == 0, H.scrub(r.err)
    sub = json.loads(r.out)
    assert sub["state"] == "queued" and sub["symbol"] == "A001"
    assert nrows("approvals") >= 1 and nrows("consents") >= 1 and nrows("submissions") == 1
    op.sid = sub["submission_id"]
    got = H.Http(desk.base).get(f"/v1/submissions/{op.sid}", op.fh / "secrets" / "desk.token")
    assert got.status == 200 and got.json()["state"] in ("queued", "analyzing")
    # the quota (TEST value 1 per 24 h) is counted against the user: the second submission is refused and stored nowhere
    r2 = op.finn("submit", "A002", "--said", "and A002", "--consent", "yes")
    assert r2.rc != 0 and "429" in r2.err and "refused_quota" in r2.err
    assert count_submissions(world_wf) == 1


def test_5_poll_follows_the_submission_to_a_final_state_and_publishes_privately(op, world_wf):
    r = op.finn("submissions", "poll")
    assert r.rc == 0 and json.loads(r.out) == {"finished": [], "polled": 1, "unknown": 0}
    # NOT the Desk's run job (needs a model host): its one effect on a submission is applied by SQL on the throwaway database
    world_wf.pg.psql(f"UPDATE submission SET state='not_covered' WHERE submission_id='{op.sid}'", db="desk")
    r = op.finn("submissions", "poll")
    done = json.loads(r.out)
    assert r.rc == 0 and done["finished"] == [{"state": "not_covered", "submission_id": op.sid, "symbol": "A001"}]
    rd = op.hub.make_token("finn.read2", scopes="read")
    ev = H.Http(op.hub.base).get("/v1/events?kind=submission_result", rd).json()["events"]
    mine = [e for e in ev if e["ref"] == f"submission:{op.sid}"]
    assert mine and mine[0]["payload"] == {"submission_id": op.sid, "state": "not_covered"}
    # the Server's public EventHub never saw it
    pub = H.Http(world_wf.comp("eventhub").base).get("/v1/events?kind=submission_result", world_wf.tokens["eventhub"])
    assert pub.status in (200, 404, 422) and op.sid not in pub.text


def test_6_rotate_keeps_access_in_grace(op, world_wf):
    old = {}
    for k, f in op.secrets().items():
        o = world_wf.tmp / f"old_{k}.tok"
        shutil.copyfile(f, o)
        o.chmod(0o600)
        old[k] = o
    op.old = old
    r = op.owner("user", "rotate", USER, "--grace", "1m", "--out", str(op.out))
    assert r.rc == 0, H.scrub(r.err)
    for k, f in op.secrets().items():
        assert f.read_text() != old[k].read_text(), k
        assert f.read_text().strip() not in r.out + r.err
        assert accepted(world_wf, BASE_OF[k], f), f"new {k}"
        assert accepted(world_wf, BASE_OF[k], old[k]), f"old {k} must work inside the grace"
    op.install_config()
    shutil.copyfile(op.hub_token, op.fh / "secrets" / "localhub.token")
    got = finn_reads(op)
    assert all(isinstance(v, list) and v[0] in (200, 404) for v in got.values()), got


def test_7_old_tokens_stop_after_the_grace(op, world_wf):
    time.sleep(66)       # the smallest grace any service accepts is 1m (no clock override exists)
    for k, f in op.secrets().items():
        assert accepted(world_wf, BASE_OF[k], f), f"new {k}"
        assert not accepted(world_wf, BASE_OF[k], op.old[k]), f"old {k} still works after the grace"


def test_8_revoke_removes_access_and_exactly_the_eight_files(op, world_wf):
    new = {}
    for k, f in op.secrets().items():
        n = world_wf.tmp / f"new_{k}.tok"
        shutil.copyfile(f, n)
        n.chmod(0o600)
        new[k] = n
    before = sorted(p.name for p in (op.out / USER / "secrets").iterdir())
    assert before == sorted(FILES.values())
    r = op.owner("user", "revoke", USER, "--out", str(op.out))
    assert r.rc == 0, H.scrub(r.err)
    assert r.out.count(" deleted ") == 8
    left = [p for p in (op.out / USER / "secrets").iterdir()] if (op.out / USER / "secrets").exists() else []
    assert left == []
    for k, n in new.items():
        assert not accepted(world_wf, BASE_OF[k], n), f"{k} still accepted after revoke"
    got = finn_reads(op)       # finn's copies are the revoked tokens now
    assert all(isinstance(v, str) or v[0] == 401 for v in got.values()), got


def test_9_read_only_invariants_at_the_end(world_wf):
    for name in H.SERVICE_ORDER:
        c = world_wf.comp(name)
        for m in ("PUT", "PATCH", "DELETE"):
            for t in (None, world_wf.tokens[name]):
                r = H.Http(c.base).request(m, c.spec.read_route, t, body={"x": 1})
                assert not (200 <= r.status < 300), f"{name} {m} -> {r.status}"
