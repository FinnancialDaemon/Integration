"""Layer 2: Screener <-> DataFeeder (bars), NewsFeeder (news filter), EventHub (events). Real throwaway daemons; synthetic data only."""
import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

import harness as H
from conftest import UNIVERSE, audit_rows

pytestmark = pytest.mark.interop


def test_screener_run_reads_datafeeder_bars(world, screened):
    assert screened["run"].rc == 0, H.scrub(screened["run"].out + screened["run"].err)
    assert "day closed (6 of 6)" in screened["run"].out and "3 new idea(s)" in screened["run"].out
    runs = world.http("screener").get("/v1/runs", world.tokens["screener"]).json()["runs"]
    run = next(r for r in runs if r["as_of"] == screened["old"].isoformat())
    assert run["complete"] is True and run["symbols_read"] == run["symbols_expected"] == 7     # six universe symbols + the benchmark
    # the Screener used its own DataFeeder token: the feeder's audit shows calls for it
    rows = audit_rows(world.comp("datafeeder"), "screener")
    assert rows and rows[0]["calls"] > 0


def test_idea_snapshot_matches_the_feeder_bars(world, screened):
    ideas = world.http("screener").get("/v1/ideas", world.tokens["screener"]).json()["ideas"]
    ideas = [i for i in ideas if i["as_of"] == screened["old"].isoformat()]
    assert ideas
    for i in ideas:
        assert i["ticker"] in UNIVERSE
        close = next(r for r in H.synthetic_bars(i["ticker"], world.days) if r[0] == i["as_of"])[4]
        assert abs(Decimal(str(i["reference_price"])) - Decimal(str(close))) < Decimal("0.01"), (i["ticker"], i["reference_price"], close)


def test_grade_job_grades_the_ideas(world, screened):
    assert screened["grade"].rc == 0, screened["grade"].err
    assert "9 new grade(s)" in screened["grade"].out, screened["grade"].out
    gr = world.http("screener").get("/v1/grades", world.tokens["screener"])
    assert gr.status == 200 and len(gr.json().get("grades", [])) >= 9


def test_screener_events_reach_eventhub_with_the_screener_source(world, screened):
    eh = world.http("eventhub")
    ev = eh.get("/v1/events?limit=200", world.tokens["eventhub"]).json()["events"]
    kinds = {}
    for e in ev:
        kinds.setdefault(e["kind"], []).append(e)
    for k in ("eod_closed", "idea_published", "idea_graded"):
        assert k in kinds, f"no {k} event in EventHub (kinds seen: {sorted(kinds)})"
        assert all(e["source"] == "screener" for e in kinds[k])
    assert len(kinds["idea_published"]) >= 3 and len(kinds["idea_graded"]) >= 9
    p = kinds["eod_closed"][0]["payload"]
    assert set(p) == {"as_of", "symbols_with_bar", "universe_size"} and p["universe_size"] == 6
    assert audit_rows(world.comp("eventhub"), "screener")[0]["calls"] > 0


def test_price_drop_event(world, screened):
    sc = world.comp("screener")
    drop_day = screened["drop_day"]
    off_hours = datetime(drop_day.year, drop_day.month, drop_day.day,
                         23, 30, tzinfo=timezone.utc)
    off = H.screener_at(sc, off_hours, "drop", "--dry-run")
    assert off.rc == 0 and "outside window" in off.out, off.out + off.err
    out = screened["drop"].out
    assert screened["drop"].rc == 0, screened["drop"].err
    import re
    day = drop_day.date().isoformat()
    assert f"{day}:" in out and re.search(r"\b[1-9]\d* new drop", out), out
    ev = world.http("eventhub").get("/v1/events?kind=price_drop", world.tokens["eventhub"]).json()["events"]
    assert ev and all(e["source"] == "screener" and e["subject"] == "A001" for e in ev)
    assert {e["payload"]["level"] for e in ev} <= {"300", "500", "1000"} | {300, 500, 1000}


def test_screener_reads_newsfeeder_through_a_news_filter(world, screened):
    sc, nf = world.comp("screener"), world.comp("newsfeeder")
    sess = world.session
    nf_now = datetime(sess.year, sess.month, sess.day, 12, 0, tzinfo=timezone.utc)
    H.seed_newsfeeder(nf, "A004", n=2, now=nf_now)           # items tagged for ONE symbol, dated on the screened session
    prof = world._screener_profile()
    prof["name"] = "it_news"
    prof["pipelines"]["swing"]["strategies"][0]["filters"].append({"field": "news_count_3d", "op": ">=", "value": "1"})
    f = sc.root / "profile_news.json"
    f.write_text(json.dumps(prof))
    assert sc.cli("profile", "set", str(f)).rc == 0
    assert sc.cli("profile", "use", "it_news").rc == 0
    r = sc.cli("run", "--as-of", sess.isoformat(), "--allow-reprofile")
    assert r.rc == 0, H.scrub(r.out + r.err)
    ideas = world.http("screener").get("/v1/ideas", world.tokens["screener"]).json()["ideas"]
    new = [i for i in ideas if i["as_of"] == sess.isoformat() and i.get("strategy") == "liquid"]
    if "news_unavailable" in r.out:
        pytest.fail(f"NewsFeeder was unreachable for the Screener: {r.out}")
    assert [i["ticker"] for i in new] == ["A004"], (r.out, [i["ticker"] for i in new])
    rows = audit_rows(nf, "screener")
    assert rows and rows[0]["calls"] > 0
