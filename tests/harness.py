"""Shared harness of the cross-component integration suite (layers 1 and 2; layers 3 and 4 build on it).

Read tests/integration/README.md first. What is here:

  COMPONENTS / Comp   one entry per service: where its repo and venv are, how its CLI is called, how its daemon is
                      started, which read route proves it works. `Comp.cli(...)` runs the component's OWN CLI (its
                      console script, or `python -m <module>` from its own venv when the venv has no script) with a
                      scrubbed environment (HOME, every component home and every sibling URL point into the tmp dir or
                      to a dead port). `Comp.token(...)` is the service's own `tokens|token ...` command group.
  Daemon              start / wait for /v1/health / log capture / kill, one per component.
  Http                tiny urllib client (Bearer token read from a FILE at call time, never printed, never logged).
  Pg                  throwaway PostgreSQL cluster (Homebrew postgresql@17, trust auth, loopback, free port, short socket).
  free_port()         ports from 59000-59999, never one of the owner's (8701-8708, 8714, 8804, 8808).
  seed_*()            synthetic data for DataFeeder (seeded generator), NewsFeeder, EventHub kinds, Desk bundle.

SAFETY RULES (hard, enforced here):
  * every home lives under the pytest tmp dir (physical path); HOME is redirected too, so `~/.x` defaults can never hit
    the owner's data; the owner's live DataFeeder URL default is replaced by a dead URL in every subprocess;
  * ports: OS-free, 59000-59999, loopback only; processes are tracked by Popen object and killed by pid (never pkill by name);
  * no token value is ever printed or logged: tokens are written by each service's `--file` and read by the client from the file.
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import random
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

def _default_pg_bin() -> Path:
    brew = Path("/opt/homebrew/opt/postgresql@17/bin")
    return brew if brew.exists() else Path("/usr/lib/postgresql/17/bin")


ROOT = Path(os.environ.get("FINND_REPOS") or os.environ.get("FINN_INTEGRATION_ROOT") or Path(__file__).resolve().parents[2]).resolve()  # parent of the Integration repo by default
PG_BIN = Path(os.environ.get("FINN_INTEGRATION_PG_BIN") or _default_pg_bin())
FORBIDDEN_PORTS = set(range(8701, 8709)) | {8714, 8804, 8808}
DEAD_URL = "http://127.0.0.1:1/v1"          # replaces every default that would point at a live daemon of the owner


# ---------------------------------------------------------------- ports
_used_ports: set[int] = set()


def free_port() -> int:
    """A free loopback port in 59000-59999 (checked by binding it), never an owner port, never handed out twice."""
    rnd = random.SystemRandom()
    for _ in range(500):
        p = rnd.randint(59000, 59999)
        if p in FORBIDDEN_PORTS or p in _used_ports:
            continue
        with contextlib.closing(socket.socket()) as s:
            try:
                s.bind(("127.0.0.1", p))
            except OSError:
                continue
        _used_ports.add(p)
        return p
    raise RuntimeError("no free port in 59000-59999")


# ---------------------------------------------------------------- component table
@dataclass(frozen=True)
class Spec:
    name: str                 # key used by the tests
    repo: str                 # directory under ROOT
    branch: str               # branch that must be checked out
    script: str               # console script in <repo>/.venv/bin
    module: str               # fallback: python -m module (the venv has no console script, e.g. Screener, Desk)
    home_env: str             # the component's own home variable
    token_group: str          # `tokens` or `token`
    suffix: str               # token name suffix <user>.<suffix>
    read_route: str           # a GET route that needs a token
    pre: tuple = ()           # global args before the verb (registrar: --plane hub)
    pythonpath: str = ""      # extra PYTHONPATH relative to the repo (Desk: src, its venv has no editable install)
    home_flag: bool = True    # `--home H` global flag exists
    serve_verb: str = "run"
    port_flag: bool = True    # `--port N` global flag (Registrar-Hub: `serve --port N`)


COMPONENTS: dict[str, Spec] = {s.name: s for s in (
    Spec("datafeeder", "DataFeeder", "main", "datafeeder", "datafeeder", "DATAFEEDER_HOME", "tokens", "datafeeder", "/v1/symbols"),
    Spec("newsfeeder", "NewsFeeder", "main", "newsfeeder", "newsfeeder", "NEWSFEEDER_HOME", "tokens", "newsfeeder", "/v1/news"),
    Spec("eventhub", "EventHub", "main", "eventhub", "eventhub", "EVENTHUB_HOME", "tokens", "eventhub", "/v1/events"),
    Spec("screener", "Screener", "main", "screener", "screener", "SCREENER_HOME", "tokens", "screener", "/v1/ideas", serve_verb="serve"),
    Spec("registrar", "Registrar", "main", "registrar", "registrar", "REGISTRAR_HOME", "token", "registrar", "/v1/theses",
         pre=("--plane", "hub"), home_flag=False, serve_verb="serve", port_flag=False),
    Spec("predictor", "Predictor", "main", "predictor", "predictor", "PREDICTOR_HOME", "tokens", "predictor", "/v1/scores", serve_verb="serve"),
    Spec("desk", "Desk", "main", "desk", "desk", "DESK_HOME", "tokens", "desk", "/v1/submissions/none", serve_verb="serve",
         pythonpath="src"),
)}
FINN_REPO, FINN_BRANCH = "Analysts", "main"
SERVICE_ORDER = ("datafeeder", "newsfeeder", "eventhub", "screener", "registrar", "predictor", "desk")


def git_branch(repo: Path) -> str:
    r = subprocess.run(["git", "-C", str(repo), "branch", "--show-current"], capture_output=True, text=True)
    return r.stdout.strip()


SELF_BRANCH = git_branch(Path(__file__).resolve().parents[1])


def branch_ok(repo: Path, expected: str) -> bool:
    return git_branch(repo) in {expected, SELF_BRANCH}


def python_of(repo: str) -> Path:
    return ROOT / repo / ".venv" / "bin" / "python"


def base_env(home: Path) -> dict:
    """The scrubbed environment of every subprocess: nothing is inherited but PATH and locale."""
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", "HOME": str(home),
            "DATAFEEDER_URL": DEAD_URL, "NEWSFEEDER_URL": DEAD_URL, "EVENTHUB_URL": DEAD_URL,
            "PYTHONDONTWRITEBYTECODE": "1"}


@dataclass
class Result:
    rc: int
    out: str
    err: str


class Comp:
    """One component with its own throwaway home. `env` holds anything the component reads from the environment (DSNs...)."""

    def __init__(self, spec: Spec, root: Path):
        self.spec = spec
        self.name = spec.name
        self.repo = ROOT / spec.repo
        self.root = root / spec.name
        self.home = self.root / "home"
        self.home.mkdir(parents=True)
        self.fakehome = self.root / "userhome"
        self.fakehome.mkdir()
        self.tokdir = self.root / "tokens"
        self.tokdir.mkdir(mode=0o700)
        self.port = free_port()
        self.env: dict[str, str] = {}
        self.proc: subprocess.Popen | None = None
        self.log = self.root / "daemon.log"
        self._n = 0

    # -- command lines
    def exe(self) -> list[str]:
        script = self.repo / ".venv" / "bin" / self.spec.script
        if script.exists():
            return [str(script)]
        return [str(python_of(self.spec.repo)), "-m", self.spec.module]

    def full_env(self) -> dict:
        e = base_env(self.fakehome)
        e[self.spec.home_env] = str(self.home)
        if self.spec.pythonpath:
            e["PYTHONPATH"] = str(self.repo / self.spec.pythonpath)
        e.update(self.env)
        return e

    def argv(self, *args: str, port: bool = False) -> list[str]:
        pre = list(self.spec.pre)
        if self.spec.home_flag:
            pre += ["--home", str(self.home)]
        if port and self.spec.port_flag:
            pre += ["--port", str(self.port)]
        return self.exe() + pre + list(args)

    def cli(self, *args: str, timeout: int = 90, port: bool = False) -> Result:
        p = subprocess.run(self.argv(*args, port=port), capture_output=True, text=True, timeout=timeout,
                           env=self.full_env(), cwd=str(self.root))
        return Result(p.returncode, p.stdout, p.stderr)

    def token(self, *args: str) -> Result:
        return self.cli(self.spec.token_group, *args)

    # -- tokens
    def new_token_path(self, name: str) -> Path:
        self._n += 1
        return self.tokdir / f"{name}.{self._n}.tok"

    def make_token(self, name: str, *, scopes: str | None = None, ttl: str = "1d", extra: tuple = ()) -> Path:
        """Create `name` with the service's own CLI (`create NAME --ttl N --file PATH`); returns the file. Never prints the secret."""
        path = self.new_token_path(name.replace(".", "_"))
        args = ["create", name, "--ttl", ttl, "--file", str(path)]
        if scopes:
            args += ["--scopes", scopes]
        args += list(extra)
        r = self.token(*args)
        if r.rc != 0 or not path.exists():
            raise RuntimeError(f"{self.name}: token create failed rc={r.rc}: {scrub(r.err or r.out)[:300]}")
        return path

    # -- daemon
    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def serve_argv(self) -> list[str]:
        if self.name == "registrar":
            return self.argv(self.spec.serve_verb, "--port", str(self.port))
        return self.argv(self.spec.serve_verb, port=True)

    def start(self, timeout: float = 40) -> None:
        logf = open(self.log, "ab")
        self.proc = subprocess.Popen(self.serve_argv(), stdout=logf, stderr=subprocess.STDOUT, env=self.full_env(),
                                     cwd=str(self.root), start_new_session=True)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.name}: daemon exited rc={self.proc.returncode}: {scrub(self.log_tail())}")
            try:
                r = Http(self.base).get("/v1/health")
                if r.status == 200:
                    return
            except OSError:
                pass
            time.sleep(0.3)
        raise RuntimeError(f"{self.name}: no /v1/health within {timeout}s: {scrub(self.log_tail())}")

    def log_tail(self, n: int = 600) -> str:
        try:
            return self.log.read_text(errors="replace")[-n:]
        except OSError:
            return ""

    def stop(self) -> None:
        p = self.proc
        if not p or p.poll() is not None:
            return
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(p.pid, signal.SIGTERM)
        try:
            p.wait(timeout=8)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(p.pid, signal.SIGKILL)
            p.wait(timeout=5)

    def alive(self) -> bool:
        return bool(self.proc and self.proc.poll() is None)


SECRET_RE = re.compile(r"\b(?:df|nf|sc|eh|ds|rg|pd)_[A-Za-z0-9_\-+/=.]{8,}|[A-Za-z0-9_\-+/=]{40,}")


def scrub(text: str) -> str:
    """Remove anything that looks like a token before it can reach a failure message."""
    return SECRET_RE.sub("<redacted>", text or "")


# ---------------------------------------------------------------- HTTP
@dataclass
class Resp:
    status: int
    text: str
    headers: dict = field(default_factory=dict)

    def json(self):
        return json.loads(self.text)


_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Http:
    """urllib client. `token` is a FILE path read at call time; the value never leaves this function."""

    def __init__(self, base: str, timeout: float = 15):
        self.base, self.timeout = base.rstrip("/"), timeout

    def request(self, method: str, path: str, token: Path | str | None = None, body=None, headers: dict | None = None) -> Resp:
        h = dict(headers or {})
        if token is not None:
            h["Authorization"] = "Bearer " + Path(token).read_text().strip()
        data = None
        if body is not None:
            data = body if isinstance(body, bytes) else json.dumps(body).encode()
            h.setdefault("Content-Type", "application/json")
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=h)
        try:
            with _opener.open(req, timeout=self.timeout) as r:
                return Resp(r.status, r.read().decode("utf-8", "replace"), dict(r.headers))
        except urllib.error.HTTPError as e:
            return Resp(e.code, e.read().decode("utf-8", "replace"), dict(e.headers))

    def get(self, path, token=None, **kw):
        return self.request("GET", path, token, **kw)


def listening(port: int) -> list[str]:
    """`lsof` view of the LISTEN sockets on a port (the addresses, e.g. '127.0.0.1:59123')."""
    p = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-Fn"], capture_output=True, text=True)
    return sorted({ln[1:] for ln in p.stdout.splitlines() if ln.startswith("n")})


def lan_address() -> str | None:
    """This host's non-loopback address (no packet is sent), or None when there is none."""
    with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_DGRAM)) as s:
        try:
            s.connect(("192.0.2.1", 9))
            ip = s.getsockname()[0]
        except OSError:
            return None
    return None if ip.startswith("127.") else ip


# ---------------------------------------------------------------- PostgreSQL
class Pg:
    """A throwaway cluster: initdb in `datadir`, trust auth on 127.0.0.1 only, free port, short socket dir under /tmp."""

    def __init__(self, datadir: Path):
        self.datadir = datadir
        self.port = free_port()
        self.sock = Path(tempfile.mkdtemp(prefix="fi-", dir="/tmp"))
        self.log = datadir.parent / "pg.log"
        self.up = False

    @staticmethod
    def available() -> str | None:
        for b in ("initdb", "pg_ctl", "psql"):
            if not (PG_BIN / b).exists():
                return f"PostgreSQL binary {PG_BIN / b} not found (install Homebrew postgresql@17 or set FINN_INTEGRATION_PG_BIN)"
        return None

    def start(self) -> None:
        subprocess.run([str(PG_BIN / "initdb"), "-D", str(self.datadir), "-A", "trust", "-U", "postgres", "-E", "UTF8"],
                       check=True, capture_output=True)
        opts = f"-p {self.port} -c listen_addresses=127.0.0.1 -c unix_socket_directories={self.sock} -c fsync=off"
        subprocess.run([str(PG_BIN / "pg_ctl"), "-D", str(self.datadir), "-o", opts, "-l", str(self.log), "-w", "start"],
                       check=True, capture_output=True)
        self.up = True

    def psql(self, sql: str | None = None, *, db: str = "postgres", file: Path | None = None, variables: dict | None = None) -> str:
        cmd = [str(PG_BIN / "psql"), "-X", "-q", "-h", "127.0.0.1", "-p", str(self.port), "-U", "postgres", "-d", db, "-v", "ON_ERROR_STOP=1"]
        for k, v in (variables or {}).items():
            cmd += ["-v", f"{k}={v}"]
        cmd += ["-f", str(file)] if file else ["-c", sql]
        p = subprocess.run(cmd, capture_output=True, text=True)
        if p.returncode:
            raise RuntimeError(f"psql failed: {p.stderr[-400:]}")
        return p.stdout

    def createdb(self, name: str) -> None:
        self.psql(f'CREATE DATABASE "{name}"')

    def dsn(self, db: str, user: str = "postgres") -> str:
        return f"postgresql://{user}@127.0.0.1:{self.port}/{db}"

    def stop(self) -> None:
        if self.up:
            subprocess.run([str(PG_BIN / "pg_ctl"), "-D", str(self.datadir), "-m", "fast", "-w", "stop"], capture_output=True)
            self.up = False
        shutil.rmtree(self.sock, ignore_errors=True)


# ---------------------------------------------------------------- synthetic data
def last_session_before_today(today: date | None = None) -> date:
    d = (today or date.today()) - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


# Dates the seeded calendar treats as closed (so the synthetic history has no bar there): the 2026 NYSE full-day holidays, listed in the
# Screener profile too.
HOLIDAYS = tuple(date(2026, m, d) for m, d in ((1, 1), (1, 19), (2, 16), (4, 3), (5, 25), (6, 19), (7, 3), (9, 7), (11, 26), (12, 25)))


def sessions(end: date, n: int) -> list[date]:
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5 and d not in HOLIDAYS:
            out.append(d)
        d -= timedelta(days=1)
    return sorted(out)


def synthetic_bars(symbol: str, days: list[date], seed: int = 20261208) -> list[tuple]:
    """(ts, open, high, low, close, volume): a seeded random walk. Synthetic, not market data; the same input gives the same rows."""
    rnd = random.Random(f"{seed}:{symbol}")
    price = 50 + rnd.random() * 100
    rows = []
    for d in days:
        o = price
        c = max(1.0, o * (1 + rnd.uniform(-0.02, 0.02)))
        hi, lo = max(o, c) * 1.005, min(o, c) * 0.995
        rows.append((d.isoformat(), round(o, 4), round(hi, 4), round(lo, 4), round(c, 4), float(rnd.randint(2_000_000, 9_000_000))))
        price = c
    return rows


def seed_datafeeder(comp: Comp, symbols: list[str], days: list[date]) -> None:
    """Write synthetic daily bars into the throwaway SQLite market.db of a DataFeeder (before or while its daemon runs).
    Why not the CLI: every bar source of the DataFeeder is a live provider (network), which this suite never uses."""
    db = comp.home / "instances" / "default" / "market.db"
    con = sqlite3.connect(db, timeout=30)
    try:
        for sym in symbols:
            for ts, o, h, l, c, v in synthetic_bars(sym, days):
                # ingest_time: after that day's close (21:00Z + 1h), so the point-in-time reads see the bar as of the evening
                ing = f"{ts}T22:30:00+00:00"
                con.execute("INSERT OR REPLACE INTO bars (symbol, timeframe, ts, open, high, low, close, volume) VALUES (?,?,?,?,?,?,?,?)",
                            (sym, "1d", ts, o, h, l, c, v))
                con.execute("INSERT INTO bars_log (symbol, timeframe, ts, ingest_time, source, open, high, low, close, volume) VALUES (?,?,?,?,?,?,?,?,?,?)",
                            (sym, "1d", ts, ing, "synthetic", o, h, l, c, v))
        con.commit()
    finally:
        con.close()


def seed_newsfeeder(comp: Comp, symbol: str, n: int = 3, now: datetime | None = None) -> None:
    """Insert `n` synthetic items tagged `symbol` into the throwaway SQLite news.db (the sources are live crawlers)."""
    now = now or datetime.now(timezone.utc)
    db = next((comp.home / "instances" / "default").glob("news.db"))
    con = sqlite3.connect(db, timeout=30)
    try:
        for i in range(n):
            t = (now - timedelta(hours=i + 1)).strftime("%Y-%m-%dT%H:%M:%S+00:00")
            cur = con.execute("INSERT INTO items (source, url, title, body, published_at, fetched_at, sort_at, raw_hash, status) VALUES (?,?,?,?,?,?,?,?,?)",
                              ("synthetic", f"https://example.invalid/{symbol}/{i}", f"synthetic item {i} {symbol}", "", t, t, t,
                               hashlib.sha256(f"{symbol}{i}".encode()).hexdigest(), "new"))
            con.execute("INSERT INTO item_tickers (item_id, ticker, method, confidence) VALUES (?,?,?,?)", (cur.lastrowid, symbol, "seed", 1.0))
        con.commit()
    finally:
        con.close()


# A minimal valid desk-bundle/1, built the way Registrar/tests/registrar/hub_helpers.py::make builds it (origin of the shape),
# with dates relative to a given session so the Hub's late-filing guard sees a fresh filing.
def canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def make_bundle(symbol: str, session: date, idea_id: str = "idea-1", origin: str = "system", visibility: str = "public") -> dict:
    bars_as_of = f"{session.isoformat()}T21:00:00Z"
    nxt = session + timedelta(days=1)
    valid_until, time_stop = (session + timedelta(days=4)).isoformat(), (session + timedelta(days=9)).isoformat()
    plan = {"ticker": symbol, "entry_price": "100", "entry_zone": {"low": "99", "high": "101"}, "entry_valid_until": valid_until,
            "stop_price": "95", "target_price": "110", "time_stop_date": time_stop, "rationale": "synthetic test rationale"}
    derived = {"expected_profit_pct": "10.000000", "max_risk_pct": "5.000000", "risk_reward": "2.000000", "horizon_sessions": 7,
               "reference_price": "99.50"}
    ev = [{"ref": f"https://server/v1/bars/{symbol}", "note": "synthetic note"}]
    validator = {"valid": True, "rules": [{"rule": "V2", "passed": True, "detail": "99 < 100"}], "derived": dict(derived),
                 "profile_hash": "p" * 8, "bars_as_of": bars_as_of}
    draft = {"draft_id": f"{idea_id}-d1", "n": 1,
             "body": {"decision": "PROPOSE", "reasons": ["why"], "plan": dict(plan), "evidence": ev}, "validator": validator}
    del nxt
    return {"schema": "desk-bundle/1",
            "idea": {"idea_id": idea_id, "origin": origin, "symbol": symbol, "benchmark": "SPY", "plan_date": session.isoformat(),
                     "bars_as_of": bars_as_of, "visibility": visibility},
            "drafts": [draft],
            "verdicts": [{"verdict_id": f"{idea_id}-v1", "draft_id": f"{idea_id}-d1", "round": 1, "verdict": "approve",
                          "concerns": [{"severity": "low", "text": "c"}]}],
            "thesis": {"thesis_id": f"th-{idea_id}", "version": 1, "draft_id": f"{idea_id}-d1", "plan": dict(plan), "derived": dict(derived),
                       "snapshot": {"reference_price": "99.50", "bars_as_of": bars_as_of}, "evidence": ev, "approved": True}}


def write_bundle(desk_dir: Path, bundle: dict, name: str = "run1-1", instance_id: str = "desk") -> Path:
    n = 1 + len(bundle["drafts"]) + len(bundle["verdicts"]) + (1 if bundle["thesis"] else 0)
    env = {"instance_id": instance_id, "count": n, "bundle_sha256": hashlib.sha256(canonical(bundle).encode()).hexdigest()}
    (desk_dir / "outbox").mkdir(parents=True, exist_ok=True)
    p = desk_dir / "outbox" / f"{name}.bundle.json"
    p.write_text(json.dumps({"envelope": env, "bundle": bundle}, sort_keys=True))
    return p


# ---------------------------------------------------------------- finn (Analysts) driver
def make_wrappers(bindir: Path, comps: dict[str, Comp]) -> None:
    """One executable per service name in `bindir` (what `finn user` looks up on PATH). Each exec's the component's OWN CLI
    (console script, or `python -m` of its own venv when the venv has none) with that component's throwaway home in the environment."""
    bindir.mkdir(parents=True, exist_ok=True)
    for name, c in comps.items():
        envs = " ".join(f"{k}={_sh(v)}" for k, v in c.full_env().items() if k not in ("PATH", "HOME", "LANG"))
        body = f"#!/bin/sh\nexec env {envs} {' '.join(_sh(x) for x in c.exe())} \"$@\"\n"
        p = bindir / c.spec.script
        p.write_text(body)
        p.chmod(0o755)


def _sh(v: str) -> str:
    return "'" + str(v).replace("'", "'\\''") + "'"


def finn(world, python: Path, finn_home: Path, *args: str, timeout: int = 120, path_first: Path | None = None, role: str = "owner") -> Result:
    env = base_env(finn_home)
    env["FINN_HOME"] = str(finn_home)
    env["FINN_AGENT_ROLE"] = role
    if path_first:
        env["PATH"] = f"{path_first}:{env['PATH']}"
    code = "import sys; from finn.cli import main; sys.exit(main())"
    p = subprocess.run([str(python), "-c", code, *args], capture_output=True, text=True, timeout=timeout, env=env, cwd=str(finn_home))
    return Result(p.returncode, p.stdout, p.stderr)


def seed_quote(comp: Comp, symbol: str, price: float, prev_close: float, ts: str | None = None) -> None:
    """Write one synthetic quote (also its latest_quote row) into a throwaway SQLite DataFeeder: the quote providers are live."""
    ts = ts or datetime.now(timezone.utc).isoformat()
    con = sqlite3.connect(comp.home / "instances" / "default" / "market.db", timeout=30)
    try:
        for t in ("quotes", "latest_quote"):
            con.execute(f"INSERT OR REPLACE INTO {t} (symbol, ts, source, price, bid, ask, volume, prev_close) VALUES (?,?,?,?,?,?,?,?)",
                        (symbol, ts, "synthetic", price, price, price, 1000.0, prev_close))
        con.commit()
    finally:
        con.close()


def seed_future_bars(comp: Comp, symbols: list[str], past_days: list[date], future_days: list[date], ingest_time: datetime) -> None:
    """Synthetic bars for sessions AFTER `past_days`, continuing the same seeded walk, arriving now (ingest_time = `ingest_time`)."""
    con = sqlite3.connect(comp.home / "instances" / "default" / "market.db", timeout=30)
    ing = ingest_time.isoformat()
    try:
        for sym in symbols:
            for ts, o, h, l, c, v in synthetic_bars(sym, list(past_days) + list(future_days))[len(past_days):]:
                con.execute("INSERT OR REPLACE INTO bars (symbol, timeframe, ts, open, high, low, close, volume) VALUES (?,?,?,?,?,?,?,?)",
                            (sym, "1d", ts, o, h, l, c, v))
                con.execute("INSERT INTO bars_log (symbol, timeframe, ts, ingest_time, source, open, high, low, close, volume) VALUES (?,?,?,?,?,?,?,?,?,?)",
                            (sym, "1d", ts, ing, "synthetic", o, h, l, c, v))
        con.commit()
    finally:
        con.close()


def registrar_at(comp: Comp, at: datetime, *args: str, timeout: int = 120) -> Result:
    """Run the Registrar-Hub's own CLI (`registrar.cli.main`, plane hub) with the Registrar's application clock frozen at `at` (UTC), the
    way its own tests simulate time. There is no clock flag on the CLI; the database's ingest_time stays real, the DataFeeder is asked
    `asof=at`, so only bars known at `at` are visible (the bars' ingest_time are seeded one evening after each session)."""
    code = ("import sys\nfrom datetime import datetime\nfrom registrar import clock, cli\n"
            "at = datetime.fromisoformat(sys.argv[1])\n"
            "with clock.frozen(at):\n    sys.exit(cli.main(['--plane', 'hub'] + sys.argv[2:]))\n")
    p = subprocess.run([str(python_of(comp.spec.repo)), "-c", code, at.isoformat(), *args], capture_output=True, text=True, timeout=timeout,
                       env=comp.full_env(), cwd=str(comp.root))
    return Result(p.returncode, p.stdout, p.stderr)


def screener_at(comp: Comp, at: datetime, *args: str,
                timeout: int = 120) -> Result:
    """Run the Screener's CLI (`screener.cli.main`) with its injectable
    `FakeClock` frozen at `at` (UTC), the way its own tests simulate
    market hours. There is no clock flag on the CLI."""
    code = ("import sys\n"
            "from datetime import datetime\n"
            "from screener import cli\n"
            "from screener.clock import FakeClock\n"
            "at = datetime.fromisoformat(sys.argv[1])\n"
            "sys.exit(cli.main(['--home', sys.argv[2]] + sys.argv[3:],"
            " clock=FakeClock(at)))\n")
    py = str(python_of(comp.spec.repo))
    p = subprocess.run([py, "-c", code, at.isoformat(), str(comp.home),
                        *args], capture_output=True, text=True,
                       timeout=timeout, env=comp.full_env(),
                       cwd=str(comp.root))
    return Result(p.returncode, p.stdout, p.stderr)
