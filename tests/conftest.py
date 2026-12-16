"""Fixtures of the integration suite. See README.md and harness.py.

`world` (session): throwaway PostgreSQL + the seven services, each with its own throwaway home, seeded with synthetic data and
started on a free port. A component that cannot be built or started is recorded in `world.failed[name]` and the tests that need
it SKIP with that reason (the final report lists every skip). `svc(name)` is the per-component fixture factory.
All numbers set on a component (marked TEST below) are test values, not a recommendation.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import harness as H  # noqa: E402

MARKERS = {
    "interfaces": "layer 1: one component at a time (health, auth, read-only, loopback, token CLI contract)",
    "interop": "layer 2: pairs of real throwaway daemons",
    "server_workflow": "layer 3: the Server workflow (added later on this harness)",
    "full_workflow": "layer 4: Server plus Workstation workflow (added later on this harness)",
    "slow": "takes more than a few seconds",
}


def pytest_configure(config):
    for k, v in MARKERS.items():
        config.addinivalue_line("markers", f"{k}: {v}")


UNIVERSE = ["A001", "A002", "A003", "A004", "A005", "A006"]


class World:
    def __init__(self, tmp: Path):
        self.tmp = tmp
        self.failed: dict[str, str] = {}
        self.notes: dict[str, str] = {}          # things the world could not do (reported as NOT COVERED)
        self.pg: H.Pg | None = None
        self.c: dict[str, H.Comp] = {}
        self.session = H.last_session_before_today()
        self.days = H.sessions(self.session, 200)
        self.tokens: dict[str, Path] = {}        # "<component>" -> a read token file of the test client
        self.tmp_finn = tmp / "finn"

    def comp(self, name: str) -> H.Comp:
        if name in self.failed:
            pytest.skip(f"{name} could not start: {self.failed[name]}")
        return self.c[name]

    def http(self, name: str) -> H.Http:
        return H.Http(self.comp(name).base)

    def all_up(self) -> bool:
        return all(n in self.c and n not in self.failed for n in H.SERVICE_ORDER)

    # ---- build
    def build(self) -> None:
        reason = H.Pg.available()
        if reason:
            self.pgfail = reason
        else:
            try:
                self.pg = H.Pg(self.tmp / "pgdata")
                self.pg.start()
            except Exception as e:  # noqa: BLE001
                self.pgfail = f"throwaway PostgreSQL did not start: {e}"
                self.pg = None
        pg_needed = {"screener", "registrar", "predictor", "desk"}
        for name in H.SERVICE_ORDER:
            spec = H.COMPONENTS[name]
            repo = H.ROOT / spec.repo
            if not repo.is_dir():
                self.failed[name] = f"repo {repo} missing"
                continue
            br = H.git_branch(repo)
            if not H.branch_ok(repo, spec.branch):
                self.failed[name] = f"{spec.repo} is on branch {br!r}, the suite expects {spec.branch!r}"
                continue
            if not H.python_of(spec.repo).exists():
                self.failed[name] = f"no venv at {H.python_of(spec.repo)}"
                continue
            if name in pg_needed and self.pg is None:
                self.failed[name] = getattr(self, "pgfail", "no PostgreSQL")
                continue
            self.c[name] = H.Comp(spec, self.tmp)
        for name in H.SERVICE_ORDER:
            if name in self.failed:
                continue
            try:
                getattr(self, f"_setup_{name}")(self.c[name])
            except Exception as e:  # noqa: BLE001
                self.failed[name] = H.scrub(f"setup/start failed: {type(e).__name__}: {e}")[:500]

    # ---- per component
    def _start(self, c: H.Comp) -> None:
        c.start()

    def _setup_datafeeder(self, c):
        assert c.cli("db", "use", "sqlite").rc == 0
        c.cli("lists", "create", "universe"); c.cli("lists", "add", "universe", *UNIVERSE)
        c.cli("lists", "create", "benchmarks"); c.cli("lists", "add", "benchmarks", "SPY")
        c.cli("lists", "create", "priority"); c.cli("lists", "add", "priority", UNIVERSE[0], UNIVERSE[1])
        c.cli("symbols")          # opens the store, creating market.db
        H.seed_datafeeder(c, UNIVERSE + ["SPY"], self.days)
        c.start()
        self.tokens["datafeeder"] = c.make_token("client.datafeeder")

    def _setup_newsfeeder(self, c):
        assert c.cli("db", "use", "sqlite").rc == 0
        c.cli("counts"); c.cli("news")
        H.seed_newsfeeder(c, UNIVERSE[0])
        c.start()
        self.tokens["newsfeeder"] = c.make_token("client.newsfeeder")

    def _setup_eventhub(self, c):
        kinds = {"eod_closed": "as_of,symbols_with_bar,universe_size", "idea_published": "idea_id,horizon,strategy,asset_class,profile,url",
                 "idea_graded": "idea_id,horizon_days,excess_bp,url", "price_drop": "price,prev_close,change_bp,level,quote_ts,list"}
        for k, keys in kinds.items():
            r = c.cli("kinds", "add", k, "--keys", keys, "--sources", "screener", "--note", "integration test")
            assert r.rc == 0, r.err
        r = c.cli("kinds", "add", "thesis_published", "--keys", "thesis_id,horizon,origin,url", "--sources", "registrar", "--note", "integration test")
        assert r.rc == 0, r.err
        c.start()
        self.tokens["eventhub"] = c.make_token("client.eventhub", scopes="read")

    def _pgdsn_file(self, c, db: str, name: str = "pg.dsn") -> None:
        sec = c.home / "secrets"
        sec.mkdir(exist_ok=True, mode=0o700)
        f = sec / name
        f.write_text(self.pg.dsn(db) + "\n")
        f.chmod(0o600)

    def _setup_screener(self, c):
        self.pg.createdb("screener")
        self._pgdsn_file(c, "screener")
        df, eh = self.c.get("datafeeder"), self.c.get("eventhub")
        sets = {"http.timeout_s": "10", "http.max_calls_per_minute": "100", "outbox.cap": "100"}    # TEST values, not a recommendation
        if df and "datafeeder" not in self.failed:
            sets["datafeeder.url"] = df.base
            sets["datafeeder.token_file"] = str(self._peer_token(df, "screener"))
        if eh and "eventhub" not in self.failed:
            sets["eventhub.url"] = eh.base
            sets["eventhub.token_file"] = str(eh.make_token("screener.pub", scopes="publish", extra=("--source", "screener")))
        nf = self.c.get("newsfeeder")
        if nf and "newsfeeder" not in self.failed:
            sets["newsfeeder.url"] = nf.base
            sets["newsfeeder.token_file"] = str(self._peer_token(nf, "screener"))
        for k, v in sets.items():
            r = c.cli("config", "set", k, v)
            assert r.rc == 0, f"config set {k}: {r.err or r.out}"
        prof = self._screener_profile()
        pf = c.root / "profile.json"
        pf.write_text(json.dumps(prof))
        for verb in (("set", str(pf)), ("use", prof["name"])):
            r = c.cli("profile", *verb)
            assert r.rc == 0, f"profile {verb[0]}: {r.err or r.out}"
        c.start()
        self.tokens["screener"] = c.make_token("client.screener")

    def _peer_token(self, peer: H.Comp, who: str) -> Path:
        return peer.make_token(f"{who}.{peer.spec.suffix}")

    def _screener_profile(self) -> dict:
        r = self.c["screener"].cli("profile", "example")
        body = json.loads("\n".join(ln for ln in r.out.splitlines() if not ln.startswith("#")))
        body["note"] = "integration test profile: TEST values, not a recommendation"
        body["name"] = "it_profile"
        body["eod"].update({"benchmark": "SPY", "completeness_pct": 95, "not_before_ny": "17:00", "min_bars": 60})
        body["snapshot"]["holidays"] = sorted(d.isoformat() for d in H.HOLIDAYS)
        st = body["pipelines"]["swing"]["strategies"][0]
        st.update({"name": "liquid", "filters": [{"field": "avg_dollar_volume", "op": ">=", "value": "1000000"}],
                   "rank_by": {"field": "rel_volume", "order": "desc"}, "max_ideas": 3})
        body.pop("marker", None)
        return body

    def _setup_registrar(self, c):
        self.pg.createdb("registrar_hub")
        self.pg.psql(file=H.ROOT / "Registrar" / "scripts" / "create_pg_role.sql", variables={"dbname": "registrar_hub", "skip_create_db": "1"})
        roles = {"OWNER": "registrar_owner", "": "registrar_app", "RO": "registrar_ro", "FILER": "registrar_filer",
                 "TRACKER": "registrar_tracker", "PREDICTOR": "predictor_app"}
        lines = []
        for k, role in roles.items():
            var = "REGISTRAR_" + (k + "_" if k else "") + "DSN"
            lines.append(f"{var}={self.pg.dsn('registrar_hub', role)}")
        sec = c.home / "secrets"
        sec.mkdir(mode=0o700)
        (sec / "db.env").write_text("\n".join(lines) + "\n")
        (sec / "db.env").chmod(0o600)
        r = c.cli("migrate")
        assert r.rc == 0, r.err or r.out
        # TEST values, not a recommendation: the Hub refuses ingest without these two owner settings
        for k, v in (("max_filing_lag_sessions", "3"), ("calendar_symbol", "SPY")):
            r = c.cli("settings", "set", k, v)
            assert r.rc == 0, r.err or r.out
        df = self.c.get("datafeeder")
        if df and "datafeeder" not in self.failed:      # ingest reads the calendar from the DataFeeder, never the live one
            c.env["DATAFEEDER_URL"] = df.base + "/v1"
            c.env["DATAFEEDER_TOKEN_FILE"] = str(self._peer_token(df, "registrar"))
        eh = self.c.get("eventhub")
        if eh and "eventhub" not in self.failed:
            c.env["EVENTHUB_URL"] = eh.base + "/v1"
            c.env["EVENTHUB_TOKEN_FILE"] = str(eh.make_token("registrar.pub", scopes="publish", extra=("--source", "registrar")))
        c.start()
        self.tokens["registrar"] = c.make_token("client.hub")

    def _setup_predictor(self, c):
        self.pg.createdb("predictor")
        self._pgdsn_file(c, "predictor")
        r = c.cli("config", "set", "min_sample_size", "5")      # TEST value, not a recommendation: without it every figure route answers 503
        assert r.rc == 0, r.err or r.out
        c.start()
        self.tokens["predictor"] = c.make_token("client.predictor")

    def _setup_desk(self, c):
        self.pg.createdb("desk")
        for role in ("desk_intake", "desk_run"):
            self.pg.psql(f"CREATE ROLE {role} LOGIN")
        py = H.python_of("Desk")
        code = ("import psycopg,sys\nfrom desk import ddl\n"
                "c=psycopg.connect(sys.argv[1],autocommit=True); ddl.install(c)\n")
        p = subprocess.run([str(py), "-c", code, self.pg.dsn("desk")], capture_output=True, text=True,
                           env={**H.base_env(c.fakehome), "PYTHONPATH": str(c.repo / "src")})
        assert p.returncode == 0, p.stderr[-300:]
        sec = c.home / "secrets"
        sec.mkdir(mode=0o700)
        for role in ("owner", "run"):
            (sec / f"pg_{role}.dsn").write_text(self.pg.dsn("desk") + "\n")
            (sec / f"pg_{role}.dsn").chmod(0o600)
        c.env["DESK_PG_DSN_INTAKE"] = self.pg.dsn("desk", "desk_intake")
        # Token creation is refused without a measured dry run (admission, desk.md section 5). A real dry run needs a model host, which this
        # suite never has: seed ONE dry-run record with a zero p95 cost, and set TEST numbers (not a recommendation).
        seed = ("import psycopg,sys,uuid\nc=psycopg.connect(sys.argv[1],autocommit=True)\nr=str(uuid.uuid4())\n"
                "c.execute(\"INSERT INTO run (run_id,kind,started_at,finished_at,profile_hash,complete,stop_reason,candidates,filed,published) "
                "VALUES (%s,'dry',now(),now(),'testprofile',true,'done',0,0,0)\",(r,))\n"
                "c.execute(\"INSERT INTO dry_run_figures (run_id,pool,provider,role,samples,mean_cost,p95_cost) VALUES (%s,'submission','vtest','analyst',1,0,0)\",(r,))\n")
        p = subprocess.run([str(py), "-c", seed, self.pg.dsn("desk")], capture_output=True, text=True,
                           env={**H.base_env(c.fakehome), "PYTHONPATH": str(c.repo / "src")})
        assert p.returncode == 0, p.stderr[-300:]
        for k, v in (("quota_per_user", "1"), ("quota_window_hours", "24"), ("cap.submission.vtest", "1")):     # TEST values
            r = c.cli("settings", "set", k, v)
            assert r.rc == 0, f"desk settings set {k}: {r.err or r.out}"
        c.start()
        self.tokens["desk"] = c.make_token("client.desk")

    # ---- teardown
    def shutdown(self) -> None:
        for c in self.c.values():
            c.stop()
        if self.pg:
            self.pg.stop()

    def leaks(self) -> list[str]:
        out = []
        for n, c in self.c.items():
            if c.proc and c.proc.poll() is None:
                out.append(f"{n}: pid {c.proc.pid} still alive")
            if H.listening(c.port):
                out.append(f"{n}: port {c.port} still listening")
        if self.pg:
            if H.listening(self.pg.port):
                out.append(f"postgres: port {self.pg.port} still listening")
        return out


def _world(tmp_path_factory, label):
    tmp = Path(os.path.realpath(tmp_path_factory.mktemp(label)))      # physical path: the services refuse a symlinked ancestor
    w = World(tmp)
    try:
        w.build()
        yield w
    finally:
        w.shutdown()
        left = w.leaks()
        assert not left, f"leaked processes: {left}"


@pytest.fixture(scope="session")
def world(tmp_path_factory):
    """Layers 1 and 2: the shared throwaway world."""
    yield from _world(tmp_path_factory, "fi")


@pytest.fixture(scope="session")
def world_wf(tmp_path_factory):
    """Layers 3 and 4: a SECOND, separate throwaway world (own PostgreSQL, homes, ports), so the workflow tests may mutate state freely."""
    yield from _world(tmp_path_factory, "wf")


@pytest.fixture(scope="session")
def finn_python():
    p = H.python_of(H.FINN_REPO)
    if not p.exists():
        pytest.skip(f"Analysts venv missing: {p}")
    if not H.branch_ok(H.ROOT / H.FINN_REPO, H.FINN_BRANCH):
        pytest.skip(f"Analysts is not on {H.FINN_BRANCH}")
    return p


@pytest.fixture(params=H.SERVICE_ORDER)
def svc(request, world):
    """Each of the seven services in turn (skips with the reason when it did not start)."""
    return world.comp(request.param)


@pytest.fixture(scope="session")
def screened(world):
    """The Screener has run against the throwaway DataFeeder and published to the throwaway EventHub (once per session).
    Steps: run (30 sessions back, so grading has data), grade, drop (one synthetic quote 10% below its previous close), outbox drain."""
    sc, df = world.comp("screener"), world.comp("datafeeder")
    world.comp("eventhub")
    # Freeze the market-hours clock for the drop step (deterministic
    # weekday, never wall-clock); the run/grade sessions still come from
    # the seeded synthetic calendar.
    drop_day = datetime(2023, 1, 2, tzinfo=timezone.utc)  # Monday
    old = world.days[-30]
    drop_at = datetime(drop_day.year, drop_day.month, drop_day.day,
                       15, 0, tzinfo=timezone.utc)
    steps = {"old": old, "drop_day": drop_day, "drop_at": drop_at}
    steps["run"] = sc.cli("run", "--as-of", old.isoformat())
    steps["grade"] = sc.cli("grade")
    seed_ts = (drop_at - timedelta(minutes=1)).isoformat()
    H.seed_quote(df, "A001", 90.0, 100.0, ts=seed_ts)
    steps["drop"] = H.screener_at(sc, drop_at, "drop")
    steps["drain"] = sc.cli("outbox", "drain")
    return steps


def audit_rows(comp: H.Comp, user: str) -> list:
    r = comp.token("audit", "--user", user, "--json")
    assert r.rc == 0, H.scrub(r.err)
    return json.loads(r.out)


@pytest.fixture(scope="session")
def chain(world_wf):
    """The Server chain run once on the layer 3/4 world (see chain.py)."""
    import chain as chain_mod
    return chain_mod.run_chain(world_wf)
