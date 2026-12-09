"""Layer 3: the complete SERVER chain on throwaway daemons, synthetic seeded data (chain.py runs it once; `chain` fixture).

bars in DataFeeder -> Screener run (ideas, events on EventHub) -> Desk-shaped bundles ingested by Registrar-Hub (a late one refused) ->
Hub track (twice) -> Screener grade -> events -> Predictor train + score -> /v1/scores -> finn reads the result.
Time: the Registrar's application clock is frozen per command (harness.registrar_at); every bar was seeded to arrive the evening of its
session, so point-in-time reads at a simulated time see only what was known then. All owner numbers are TEST values (README)."""
import json
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

import harness as H
from chain import N_THESES, TEST_MIN_SAMPLE

pytestmark = [pytest.mark.server_workflow, pytest.mark.slow]


def get(world, name, path):
    r = H.Http(world.comp(name).base).get(path, world.tokens[name])
    assert r.status == 200, (name, path, r.status, r.text[:200])
    return r.json()


def get_all(world, name, path, key):
    """Every row of a paged list route (limit 200 is the cap; `after` pages with the previous next_after)."""
    out, after, sep = [], None, "&" if "?" in path else "?"
    while True:
        b = get(world, name, f"{path}{sep}limit=200" + (f"&after={after}" if after is not None else ""))
        out += b[key]
        after = b.get("next_after")
        if not after:
            return out


def events(world, kind):
    out, after = [], 0
    while True:
        b = get(world, "eventhub", f"/v1/events?kind={kind}&limit=200&after={after}")
        out += b["events"]
        if not b.get("has_more"):
            return out
        after = b["next_after"]


# ---------------------------------------------------------------- the chain ran
def test_every_step_of_the_chain_succeeded(chain):
    assert all(r.rc == 0 for r in chain.runs), [r.out for r in chain.runs if r.rc]
    assert chain.ingest.rc == 0 and chain.ingest.out.count(": ingested") == N_THESES, chain.ingest.out
    assert chain.track1.rc == 0 and chain.track2.rc == 0
    assert chain.grade.rc == 0 and "new grade(s)" in chain.grade.out
    assert chain.train.rc == 0 and "trained: model" in chain.train.out, chain.train.out + chain.train.err
    assert chain.score.rc == 0 and f"scored {N_THESES} thesis(es)" in chain.score.out, chain.score.out


def test_screener_ideas_and_events_on_eventhub(world_wf, chain):
    ideas = get_all(world_wf, "screener", "/v1/ideas", "ideas")
    assert len(ideas) == 3 * len(chain.screen_dates)
    assert {i["as_of"] for i in ideas} == {d.isoformat() for d in chain.screen_dates}
    assert len(events(world_wf, "eod_closed")) == len(chain.screen_dates)
    pub = events(world_wf, "idea_published")
    assert len(pub) == len(ideas) and {e["ref"] for e in pub} == {i["idea_id"] for i in ideas}
    assert all(e["source"] == "screener" for e in pub)


def test_screener_grades_and_idea_graded_events(world_wf, chain):
    grades = get_all(world_wf, "screener", "/v1/grades", "grades")
    assert len(grades) >= 100
    graded = events(world_wf, "idea_graded")
    # the outbox cap is a TEST value (100): events beyond it are counted as capped, never silently lost
    assert 90 <= len(graded) <= len(grades) and all(e["source"] == "screener" for e in graded)
    st = world_wf.comp("screener").cli("outbox", "status")
    assert st.rc == 0 and "queued" in st.out


# ---------------------------------------------------------------- Hub
def test_hub_filed_theses_and_refused_the_late_bundle(world_wf, chain):
    ids = {t["thesis_id"] for t in get_all(world_wf, "registrar", "/v1/theses", "theses")}
    assert ids == set(chain.thesis_ids)
    assert chain.late_ingest.rc == 1 and "rejected:late_filing" in chain.late_ingest.out
    assert "max_filing_lag_sessions=3" in chain.late_ingest.out        # the TEST value
    r = H.Http(world_wf.comp("registrar").base).get("/v1/theses/th-late-1", world_wf.tokens["registrar"])
    assert r.status == 404


def test_hub_outcomes_closed_with_the_shadow_rule(world_wf, chain):
    for tid, (status, text) in chain.outcomes_after_2.items():
        assert status == 200, (tid, text[:150])
        o = json.loads(text)["outcome"]
        assert o["status"] == "closed" and o["rule_version"] == "hub-shadow-1"
        for k in ("as_of", "excess_pct", "realized_return_pct", "r_multiple", "window"):
            assert k in o, (tid, k)


def test_hub_is_append_only_across_track_runs(world_wf, chain):
    closed_first = {t: json.loads(x)["outcome"] for t, (s, x) in chain.outcomes_after_1.items() if s == 200}
    assert closed_first, "track at the simulated mid time closed nothing"
    assert len(closed_first) < N_THESES, "the mid run should leave some theses open, or the test proves little"
    for tid, before in closed_first.items():
        after = json.loads(chain.outcomes_after_2[tid][1])["outcome"]
        assert after == before, f"{tid}: closed outcome changed by a later track run"
    assert "track: {" in chain.track2.out and '"outcomes": %d' % (N_THESES - len(closed_first)) in chain.track2.out


def test_point_in_time_nothing_known_later_was_used(world_wf, chain):
    t2 = chain.marks["T2"].date().isoformat()
    for tid, (s, x) in chain.outcomes_after_1.items():
        if s == 200:
            o = json.loads(x)["outcome"]
            assert o["as_of"] <= t2 and o["window"]["exit_date"] <= t2, f"{tid}: outcome of the mid run uses a day after the simulated time"
    # the DataFeeder itself: a point-in-time read never returns a bar first stored after `asof`
    asof = "2026-09-01T12:00:00Z"
    b = H.Http(world_wf.comp("datafeeder").base).get(f"/v1/bars/A001?timeframe=1d&limit=200&asof={asof}", world_wf.tokens["datafeeder"]).json()
    assert b["point_in_time"] is True and b["bars"]
    assert all(r["ingest_time"] <= "2026-09-01T12:00:00" or r["ingest_time"] < "2026-09-01T12:00:01" for r in b["bars"])
    assert max(r["ts"] for r in b["bars"]) <= "2026-08-31"
    # Hub: received_at is the simulated filing time, never a later one
    for t in get_all(world_wf, "registrar", "/v1/theses", "theses"):
        assert datetime.fromisoformat(t["received_at"]) <= chain.marks["T1[-30]"]


def test_screener_ideas_precede_the_thesis_they_inform(world_wf, chain):
    ideas = get_all(world_wf, "screener", "/v1/ideas", "ideas")
    first_anchor = min(datetime.fromisoformat(t["received_at"]).date().isoformat()
                       for t in get_all(world_wf, "registrar", "/v1/theses", "theses"))
    assert any(i["as_of"] < first_anchor for i in ideas)       # the Predictor may only use ideas on or before a thesis's anchor day


# ---------------------------------------------------------------- Predictor
def test_predictor_scores_served_with_documented_fields(world_wf, chain):
    body = {"quality": "n/a", "status": "ready", "scores": get_all(world_wf, "predictor", "/v1/scores", "scores")}
    assert body["quality"] == "n/a" and body["status"] == "ready"
    sc = body["scores"]
    assert {s["thesis_id"] for s in sc} == set(chain.thesis_ids)
    for s in sc:
        assert set(s) >= {"thesis_id", "score", "model_version", "trained_from", "trained_through", "sample_size", "status"}
        assert s["sample_size"] >= int(TEST_MIN_SAMPLE) and 0 <= float(s["score"]) <= 1
        assert s["trained_from"] <= s["trained_through"]
    one = get(world_wf, "predictor", f"/v1/scores/{chain.thesis_ids[0]}")
    assert "quality" in one
    models = get(world_wf, "predictor", "/v1/models")["models"]
    assert models and models[0]["sample_size"] == sc[0]["sample_size"]


def test_predictor_uses_only_public_closed_outcomes_not_later_than_known(world_wf, chain):
    m = get(world_wf, "predictor", "/v1/models")["models"][0]
    last_outcome = max(json.loads(x)["outcome"]["as_of"] for s, x in chain.outcomes_after_2.values())
    assert m["trained_through"] <= last_outcome
    assert m["evaluation"]["counts"]["leak_guard"] == 0


# ---------------------------------------------------------------- finn reads the whole result
def test_finn_reads_the_whole_result(world_wf, chain, finn_python, tmp_path_factory):
    import shutil
    fh = world_wf.tmp / "finn_read"
    (fh / "secrets").mkdir(parents=True)
    routes = {"datafeeder": ["/v1/symbols", {}], "screener": ["/v1/ideas", {"limit": "200"}], "registrar": ["/v1/theses", {"limit": "200"}],
              "predictor": ["/v1/scores", {"limit": "200"}], "eventhub": ["/v1/events", {"kind": "idea_published", "limit": "1"}]}
    (fh / "config.json").write_text(json.dumps({"bases": {k: world_wf.comp(k).base for k in routes}}))
    for k in routes:
        shutil.copy(world_wf.tokens[k], fh / "secrets" / f"{k}.token")
        (fh / "secrets" / f"{k}.token").chmod(0o600)
    code = ("import json,sys\nfrom finn.config import Config\nfrom finn.client import Server\n"
            "s=Server(Config(sys.argv[1]))\nout={}\nfor k,(p,q) in json.loads(sys.argv[2]).items():\n st,b=s.get(k,p,q)\n"
            " out[k]=[st,{'ideas':len(b.get('ideas',[])),'theses':len(b.get('theses',[])),'scores':len(b.get('scores',[])),'symbols':len(b.get('symbols',[]))}]\nprint(json.dumps(out))\n")
    env = H.base_env(fh)
    env["FINN_HOME"] = str(fh)
    p = subprocess.run([str(finn_python), "-c", code, str(fh), json.dumps(routes)], capture_output=True, text=True, env=env, cwd=str(fh), timeout=60)
    assert p.returncode == 0, H.scrub(p.stderr)[-300:]
    out = json.loads(p.stdout.splitlines()[-1])
    assert all(v[0] == 200 for v in out.values()), out
    assert out["screener"][1]["ideas"] == min(200, 3 * len(chain.screen_dates))
    assert out["registrar"][1]["theses"] == N_THESES and out["predictor"][1]["scores"] == N_THESES
    assert out["datafeeder"][1]["symbols"] == 7


# ---------------------------------------------------------------- invariants over the whole session
def _token_values(world):
    vals = set()
    for f in world.tmp.rglob("*.tok"):
        t = f.read_text().strip()
        if t:
            vals.add(t)
    return vals


def test_no_secret_in_any_log_or_captured_output(world_wf, chain):
    secrets = _token_values(world_wf)
    assert len(secrets) > 10
    blob_files = [p for p in world_wf.tmp.rglob("*") if p.is_file() and p.suffix in (".log", ".out", ".err", ".txt") or p.name in ("daemon.log", "pg.log")]
    assert any(p.name == "daemon.log" for p in blob_files)
    for p in blob_files:
        text = p.read_text(errors="replace")
        for s in secrets:
            assert s not in text, f"a token value appears in {p.name}"
    outs = [r.out + r.err for r in (chain.runs + [chain.ingest, chain.late_ingest, chain.track1, chain.track2, chain.grade, chain.train, chain.score])]
    for text in outs:
        for s in secrets:
            assert s not in text
    # the DSN files hold no password in this trust-auth cluster; the Predictor/Screener logs still must not print a DSN
    for p in blob_files:
        assert "postgresql://" not in p.read_text(errors="replace"), f"a connection string appears in {p.name}"


def test_nothing_left_loopback_or_hit_a_foreign_port(world_wf, chain):
    mine = {c.port for c in world_wf.c.values()} | {world_wf.pg.port}
    foreign = set(range(8701, 8709)) | {8714, 8804, 8808}
    seen = 0
    for name, c in world_wf.c.items():
        if not c.alive():
            continue
        out = subprocess.run(["lsof", "-nP", "-a", "-p", str(c.proc.pid), "-iTCP", "-Fn"], capture_output=True, text=True).stdout
        for ln in out.splitlines():
            if not ln.startswith("n") or "->" not in ln:
                continue
            seen += 1
            local, remote = ln[1:].split("->")
            host, port = remote.rsplit(":", 1)
            assert host in ("127.0.0.1", "[::1]"), f"{name}: connection to {remote}"
            assert int(port) in mine or int(port) in {int(local.rsplit(':', 1)[1])}, f"{name}: connection to port {port} outside the session"
            assert int(port) not in foreign
    # every daemon only listens on loopback (sampled at the end of the session)
    for c in world_wf.c.values():
        assert all(a.startswith("127.0.0.1:") for a in H.listening(c.port))
    # every URL configured in the session points into it
    for c in world_wf.c.values():
        for k, v in c.env.items():
            if k.endswith("_URL"):
                assert re.match(r"http://127\.0\.0\.1:(\d+)/v1$", v) and int(re.match(r".*:(\d+)/", v).group(1)) in mine
