# Integration: cross-component suite (layers 1 to 4)

Quick start: clone the sibling repos next to this one (or set `FINND_REPOS`), then `python -m pytest tests -m "not slow"` with any Python that has pytest.

Real throwaway daemons of the seven services, driven only through their own CLIs and REST. Nothing here touches the owner's installs.

## Run

```
RUNNER=/Users/<user>/FinnancialDaemon/Analysts/.venv/bin/python     # any python with pytest; the components use their OWN venvs
cd /Users/<user>/FinnancialDaemon/Integration     # this repo
$RUNNER -m pytest tests -m interfaces        # layer 1
$RUNNER -m pytest tests -m interop           # layer 2
$RUNNER -m pytest tests -m server_workflow   # layer 3: whole Server chain (chain.py), ~15 s
$RUNNER -m pytest tests -m full_workflow     # layer 4: operator workflow with finn, ~90 s (waits out a 1m grace)
$RUNNER -m pytest tests -m "not slow"        # everything but the 66 s grace test
$RUNNER -m pytest tests -rsx                 # show skips and xfails (the REAL FINDINGs)
```
Markers: `interfaces`, `interop`, `server_workflow`, `full_workflow` (layers 3 and 4, added later on this harness), `slow`.
Whole run: about 5 minutes. `world` (layers 1-2) and `world_wf` (layers 3-4) are two separate throwaway worlds, so workflow tests may mutate state.

## Prerequisites
- Sibling repos under `~/FinnancialDaemon` (override with `FINND_REPOS`; default is the parent directory of this repo; `FINN_INTEGRATION_ROOT` is still accepted), each with `.venv`, on the expected branch, `main` for every component (a different branch makes that component SKIP with the reason): DataFeeder, NewsFeeder, EventHub, Screener, Registrar, Predictor, Desk, Analysts.
- PostgreSQL 17 (`FINN_INTEGRATION_PG_BIN` to override; defaults to
  Homebrew `/opt/homebrew/opt/postgresql@17/bin` or Ubuntu
  `/usr/lib/postgresql/17/bin`): a throwaway cluster is made per session
  (trust auth, 127.0.0.1, free port, socket dir `/tmp/fi-XXXX`). Without
  it the PostgreSQL services (Screener, Registrar-Hub, Predictor, Desk)
  SKIP; DataFeeder, NewsFeeder and EventHub run on SQLite.
- Screener, Desk and Analysts have no console script in their venvs: the harness runs `python -m screener|desk` and `finn.cli.main` from their own venvs (Desk with `PYTHONPATH=Desk/src`).

## Harness (`harness.py`, `conftest.py`)
- `Comp` = one service: its own throwaway home, a free port (59000-59999, never 8701-8708/8714/8804/8808), `cli()`, `token()` (the service's own `tokens|token` group), `start()/stop()`, log in the tmp dir. `Comp.make_token(NAME, scopes=, ttl=)` creates a token with `--file` and returns the PATH; `Http(base).get(path, token_file)` reads the file at call time. Token values are never printed or logged.
- `world` (session fixture): PostgreSQL + seven services + synthetic data; `world.comp(name)` skips with the reason when a component could not start; `world.tokens[name]` is a read token file; `svc` fixture iterates the seven services.
- `make_wrappers()` + `finn()` run `finn user ...` with a PATH that resolves the eight service CLI names to the throwaway services (role `owner`, `FINN_AGENT_ROLE`).
- Synthetic data: `synthetic_bars` (seeded random walk, not market data), `seed_datafeeder` (bars, bars_log), `seed_quote`, `seed_newsfeeder`, `make_bundle`/`write_bundle` (desk-bundle/1 in the shape of Registrar `tests/registrar/hub_helpers.py`, dates relative to the last session). Written straight into the SQLite stores because every real source is a live provider (network).
- Teardown kills each daemon by process group and PostgreSQL by `pg_ctl`; the session fails if a process or port is left.
- Every owner number set is a TEST value, not a recommendation: Screener http/outbox settings and a profile (min_bars 60, a 1,000,000 dollar-volume filter, max 3 ideas), Hub `max_filing_lag_sessions=3` and `calendar_symbol=SPY`, Predictor `min_sample_size=5`, `http.timeout_s=10`, evaluation windows and holdout dates, Desk `quota_per_user=1`, `quota_window_hours=24`, `cap.submission.vtest=1` plus one seeded dry-run record (token creation is refused without a measured dry run).

## Not covered
- Any real provider (prices, news, quotes): synthetic rows only.
- Desk run job end to end (needs a model host; `desk run --dry-run` needs a TTY and a host): bundles are synthetic, built like the Registrar's test helper, not produced by the Desk. Desk reading evidence over HTTP is not exercised, only that it accepts the `feeder_*` settings and then refuses naming the unset host keys.
- Desk has no CLI to install its schema: the harness calls `desk.ddl.install` in the Desk venv.
- Predictor `train`/`score` with a real record (it refuses below `min_sample_size`); `/v1/scores` is checked empty.
- `finn` commands that need the personal Registrar (W7: `fit`, `size`, `submit`); only `finn user` and finn's read client are tested.
- Proxy, Operator, install modes, systemd, ports 8701-8708.
- `price_drop` runs at a simulated market-window timestamp via
  `harness.screener_at` (clock-independent).

## Layers 3 and 4 notes
- `chain.py` runs the Server chain once per session on `world_wf`: Screener `run --as-of` on 12 past sessions (3 batches), Desk-shaped bundles ingested by the Hub at a SIMULATED time (`harness.registrar_at` freezes the Registrar's application clock through its own `cli.main`; there is no clock flag), Hub `track` at a simulated mid time and at the real now, Screener `grade`, Predictor `train` and `score` (TEST `min_sample_size` 4, evaluation 1/1/1 months, holdout in 2030).
- Bars were seeded to arrive the evening of their session, so a point-in-time read at a simulated time sees only what was known then.
- Layer 4 simulates the Desk run job's one effect on a submission (a final state) by SQL on the throwaway database; the run job itself needs a model host (NOT COVERED). Desk settings are read at daemon start: the test restarts the intake after enabling submissions.
- Still not covered in layers 3-4: personal Registrar (W7 database), `finn fit|size`, real providers, Desk run, grace 0 (no service accepts it; the 1m grace is waited out).
- No open xfails: all earlier findings (`--ttl` required, EventHub `quality`) were fixed in the repos and are now plain assertions. Last full run: 202 passed, 13 skipped, 0 xfailed.
