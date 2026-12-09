"""The Server chain of layer 3, run ONCE per session on `world_wf` (conftest fixture `chain`). All data synthetic; all owner numbers TEST values.

  Screener `run --as-of D` for several past sessions (ideas + events on EventHub) -> Desk-shaped bundles ingested by Registrar-Hub
  (a late one is refused) -> later synthetic bars arrive in the DataFeeder -> Hub `track` (twice) -> Screener `grade` -> Predictor `train` and `score`.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path

import harness as H

N_SCREEN_DATES = 8
N_THESES = 12
TEST_MIN_SAMPLE = "4"       # Predictor min_sample_size: TEST value, not a recommendation
TEST_LAG = "3"              # Hub max_filing_lag_sessions: TEST value (set by the world)


@dataclass
class Chain:
    screen_dates: list = field(default_factory=list)
    runs: list = field(default_factory=list)
    grade: object = None
    ingest: object = None
    late_ingest: object = None
    track1: object = None
    track2: object = None
    outcomes_after_1: dict = field(default_factory=dict)
    outcomes_after_2: dict = field(default_factory=dict)
    train: object = None
    score: object = None
    future_days: list = field(default_factory=list)
    thesis_ids: list = field(default_factory=list)
    marks: dict = field(default_factory=dict)       # timestamps of the steps (UTC), for point-in-time checks
    notes: list = field(default_factory=list)       # NOT COVERED reasons found while running


def q6(x: Decimal) -> str:
    return format(x.quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN), "f")


def thesis_bundle(symbol: str, session: date, idea_id: str, close: Decimal, offset: str, horizon_days: list[date]) -> dict:
    """A desk-bundle/1 whose plan sits around the synthetic close (entry above the close so a limit buy fills on the next session)."""
    b = H.make_bundle(symbol, session, idea_id)
    entry = (close * Decimal(offset)).quantize(Decimal("0.01"))
    stop, target = (entry * Decimal("0.97")).quantize(Decimal("0.01")), (entry * Decimal("1.03")).quantize(Decimal("0.01"))
    lo, hi = (entry * Decimal("0.99")).quantize(Decimal("0.01")), (entry * Decimal("1.01")).quantize(Decimal("0.01"))
    derived = {"expected_profit_pct": q6((target - entry) * 100 / entry), "max_risk_pct": q6((entry - stop) * 100 / entry),
               "risk_reward": q6((target - entry) / (entry - stop)), "horizon_sessions": 7, "reference_price": format(close.quantize(Decimal("0.01")), "f")}
    plan = {"ticker": symbol, "entry_price": format(entry, "f"), "entry_zone": {"low": format(lo, "f"), "high": format(hi, "f")},
            "entry_valid_until": horizon_days[2].isoformat(), "stop_price": format(stop, "f"), "target_price": format(target, "f"),
            "time_stop_date": horizon_days[6].isoformat(), "rationale": "synthetic test rationale"}
    th = b["thesis"]
    th["plan"], th["derived"] = plan, derived
    th["snapshot"]["reference_price"] = derived["reference_price"]
    d = b["drafts"][0]
    d["body"]["plan"] = dict(plan)
    d["validator"]["derived"] = dict(derived)
    return b


def weekdays_after(d: date, n: int) -> list[date]:
    out, x = [], d
    while len(out) < n:
        x += timedelta(days=1)
        if x.weekday() < 5:
            out.append(x)
    return out


def run_chain(world) -> Chain:
    c = Chain()
    c.ingest = None
    sc, df, hub, pr = world.comp("screener"), world.comp("datafeeder"), world.comp("registrar"), world.comp("predictor")
    world.comp("eventhub")
    utc = lambda: datetime.now(timezone.utc)  # noqa: E731
    today = date.today()

    # Three batches spread over several months (the Predictor's walk-forward windows are in months): ideas screened on the days before each
    # batch, the theses filed the next morning (simulated clock), tracked later.
    syms = ["A001", "A002", "A003", "A004", "A005", "A006"]
    allbars = {s: {r[0]: r for r in H.synthetic_bars(s, world.days)} for s in syms}
    batches = [-110, -70, -30]                              # index (from the end) of each batch's filing session
    c.marks["screen_start"] = utc()
    for bi in batches:
        for k in range(4):
            d = world.days[bi - 8 + k]
            c.screen_dates.append(d)
            c.runs.append(sc.cli("run", "--as-of", d.isoformat()))
    c.marks["screen_end"] = utc()
    n = 0
    for bi in batches:
        fs = world.days[bi]
        t1 = datetime(fs.year, fs.month, fs.day, 12, 45, tzinfo=timezone.utc) + timedelta(days=1)    # next morning, before the open
        c.marks[f"T1[{bi}]"] = t1
        horizon = world.days[bi + 1: bi + 12]
        desk = hub.root / f"deskchain{-bi}"
        for i in range(N_THESES // len(batches)):
            sym = syms[(n + i) % 6]
            close = Decimal(str(allbars[sym][fs.isoformat()][4]))
            iid = f"it-{n:02d}"
            H.write_bundle(desk, thesis_bundle(sym, fs, iid, close, "1.01" if i % 2 else "1.00", horizon), name=f"run1-{n:02d}")
            c.thesis_ids.append(f"th-{iid}")
            n += 1
        r = H.registrar_at(hub, t1, "ingest", "--desk", str(desk))
        c.ingest = r if c.ingest is None else type(r)(max(c.ingest.rc, r.rc), c.ingest.out + r.out, c.ingest.err + r.err)
    t1 = c.marks[f"T1[{batches[-1]}]"]
    ls = world.days[-40]
    late_close = Decimal(str(allbars["A001"][ls.isoformat()][4]))
    lb = thesis_bundle("A001", ls, "late-1", late_close, "1.01", world.days[-29:])
    late = hub.root / "desklate"
    H.write_bundle(late, lb, name="late-1")
    c.late_ingest = H.registrar_at(hub, t1, "ingest", "--desk", str(late))

    # 3. the Hub tracks twice: at a simulated mid time (some outcomes closed), then at the real now (the rest); the second run must not rewrite
    mid = world.days[-27]
    c.marks["T2"] = datetime(mid.year, mid.month, mid.day, 23, 30, tzinfo=timezone.utc)
    c.track1 = H.registrar_at(hub, c.marks["T2"], "track")
    c.outcomes_after_1 = read_outcomes(world, c.thesis_ids)
    c.marks["T3"] = utc()
    c.track2 = H.registrar_at(hub, c.marks["T3"], "track")
    c.outcomes_after_2 = read_outcomes(world, c.thesis_ids)

    # 4. Screener grades its ideas
    c.grade = sc.cli("grade")
    sc.cli("outbox", "drain")

    # 5. Predictor: owner numbers (TEST values), then train and score
    hub_tok, sc_tok = hub.make_token("predictor.hub"), sc.make_token("predictor.screener")
    for k, v in (("min_sample_size", TEST_MIN_SAMPLE), ("hub.url", hub.base), ("hub.token_file", str(hub_tok)), ("screener.url", sc.base),
                 ("screener.token_file", str(sc_tok)), ("http.timeout_s", "20"), ("evaluation.train_months", "1"), ("evaluation.test_months", "1"),
                 ("evaluation.step_months", "1"), ("holdout.start", "2030-01-01"), ("holdout.end", "2030-02-01")):
        r = pr.cli("config", "set", k, v)
        assert r.rc == 0, H.scrub(r.err or r.out)
    c.train = pr.cli("train", timeout=300)
    c.score = pr.cli("score", timeout=300)
    return c


def read_outcomes(world, ids) -> dict:
    h, t = world.http("registrar"), world.tokens["registrar"]
    out = {}
    for i in ids:
        r = h.get(f"/v1/theses/{i}/outcome", t)
        out[i] = (r.status, r.text)
    return out
