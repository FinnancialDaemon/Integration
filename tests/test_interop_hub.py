"""Layer 2: Desk filing bundle -> Registrar-Hub (ingest, /v1/theses), Hub -> EventHub (relay), Predictor <- Hub + Screener, Desk settings."""
import json

import pytest

import harness as H
from conftest import audit_rows

pytestmark = pytest.mark.interop


@pytest.fixture(scope="module")
def ingested(world):
    """One synthetic desk-bundle/1 in a Desk-shaped directory (outbox/), ingested by the Hub's own CLI (it reads its calendar from the throwaway DataFeeder)."""
    hub = world.comp("registrar")
    world.comp("datafeeder")
    desk = hub.root / "deskdir"
    good = H.write_bundle(desk, H.make_bundle("A001", world.session, "idea-1"), name="run1-1")
    tamper = json.loads(good.read_text())
    tamper["bundle"]["idea"]["symbol"] = "TAMP"
    (desk / "outbox" / "run1-2.bundle.json").write_text(json.dumps(tamper, sort_keys=True))
    r = hub.cli("ingest", "--desk", str(desk))
    return {"desk": desk, "r": r}


def test_hub_ingests_a_desk_bundle(ingested):
    out = ingested["r"].out
    assert "run1-1.bundle.json: ingested" in out, out + ingested["r"].err
    assert (ingested["desk"] / "receipts").is_dir() and any((ingested["desk"] / "receipts").iterdir())


def test_hub_rejects_a_tampered_bundle(ingested):
    assert "run1-2.bundle.json: rejected:envelope" in ingested["r"].out
    assert ingested["r"].rc == 1


def test_hub_serves_the_thesis_over_rest(world, ingested):
    body = world.http("registrar").get("/v1/theses", world.tokens["registrar"]).json()
    ids = [t.get("thesis_id") for t in body["theses"]]
    assert "th-idea-1" in ids, body
    assert "TAMP" not in json.dumps(body)
    t = world.http("registrar").get("/v1/theses/th-idea-1", world.tokens["registrar"])
    assert t.status == 200 and "quality" in t.json()
    assert "submitter" not in json.dumps(body).lower().replace("visibility", "")


def test_hub_owner_settings_are_test_values_and_the_rest_stay_unset(world, ingested):
    hub = world.comp("registrar")
    r = hub.cli("settings", "show")
    assert "max_filing_lag_sessions = 3" in r.out and "min_sample_size = UNSET" in r.out    # 3 is a TEST value; min_sample_size stays unset


def test_hub_stats_refuse_while_min_sample_size_is_unset(world, ingested):
    r = world.http("registrar").get("/v1/stats", world.tokens["registrar"])
    assert r.status == 503 or r.json().get("code") == "not_configured", r.text[:200]


def test_hub_relay_delivers_thesis_published_to_eventhub(world, ingested):
    hub = world.comp("registrar")
    r = hub.cli("relay", "--once")
    assert r.rc == 0, H.scrub(r.out + r.err)
    ev = world.http("eventhub").get("/v1/events?kind=thesis_published", world.tokens["eventhub"]).json()["events"]
    assert ev and ev[0]["source"] == "registrar" and ev[0]["subject"] == "A001" and ev[0]["ref"] == "th-idea-1"
    assert set(ev[0]["payload"]) == {"thesis_id", "horizon", "origin", "url"}
    assert audit_rows(world.comp("eventhub"), "registrar")[0]["calls"] > 0


def test_predictor_reads_hub_and_screener_and_serves_scores(world, ingested, screened):
    p, hub, sc = world.comp("predictor"), world.comp("registrar"), world.comp("screener")
    hf, sf = hub.make_token("predictor.hub"), sc.make_token("predictor.screener")
    for k, v in (("hub.url", hub.base), ("hub.token_file", str(hf)), ("screener.url", sc.base), ("screener.token_file", str(sf)),
                 ("http.timeout_s", "10")):                          # http.timeout_s: TEST value, not a recommendation
        r = p.cli("config", "set", k, v)
        assert r.rc == 0, H.scrub(r.err or r.out)
    d = p.cli("doctor")
    assert "registrar-hub   : ok" in d.out and "screener        : ok" in d.out, d.out
    assert "token files     : ok" in d.out
    # both remotes saw the Predictor's own tokens
    assert audit_rows(hub, "predictor")[0]["calls"] > 0
    assert audit_rows(sc, "predictor")[0]["calls"] > 0
    r = world.http("predictor").get("/v1/scores", world.tokens["predictor"])
    assert r.status == 200 and r.json()["scores"] == []
    # train refuses (not invents) while the evaluation windows are unset
    t = p.cli("train")
    assert t.rc == 4 and "evaluation.train_months" in t.out


def test_predictor_train_refuses_below_min_sample_size_after_reading_the_hub(world, ingested):
    p = world.comp("predictor")
    for k, v in (("evaluation.train_months", "6"), ("evaluation.test_months", "1"), ("evaluation.step_months", "1"),
                 ("holdout.start", "2027-01-01"), ("holdout.end", "2027-02-01")):        # TEST values, not a recommendation
        assert p.cli("config", "set", k, v).rc == 0
    t = p.cli("train")
    assert t.rc == 4, H.scrub(t.out + t.err)
    assert "min_sample_size" in (t.out + t.err), t.out        # one thesis, no closed outcome: below the owner's number, so it refuses
    s = p.cli("score")
    assert s.rc == 4


def test_desk_names_every_unset_host_key_once_sources_work(world):
    desk = world.comp("desk")
    for name, comp in (("DataFeeder", "datafeeder"), ("NewsFeeder", "newsfeeder"), ("Screener", "screener"), ("Registrar-Hub", "registrar")):
        c = world.c[comp]
        tf = c.make_token(f"deskreader.{c.spec.suffix}")
        assert desk.cli("settings", "set", f"feeder_url.{name}", c.base).rc == 0
        assert desk.cli("settings", "set", f"feeder_token_file.{name}", str(tf)).rc == 0
    chk = desk.cli("settings", "check")
    assert chk.rc == 4
    assert "feeder_url" not in chk.err and "feeder_token_file" not in chk.err, chk.err
    for key in ("analyst_host", "counsel_host", "analyst_vendor", "counsel_vendor"):
        assert key in chk.err
    run = desk.cli("run")        # a real run job started by the scheduler: refuses before any model call
    assert run.rc == 4 and "missing_setting" in (run.out + run.err), run.out + run.err


def test_desk_dry_run_is_owner_only(world):
    r = world.comp("desk").cli("run", "--dry-run")
    assert r.rc == 4 and "dry_run_owner_only" in r.err
