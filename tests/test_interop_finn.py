"""Layer 2: finn reads each service through config.json bases and secrets files (a throwaway FINN_HOME), using finn's own client."""
import json
import shutil
import subprocess

import pytest

import harness as H

pytestmark = pytest.mark.interop

ROUTES = {"datafeeder": "/v1/symbols", "newsfeeder": "/v1/news", "screener": "/v1/ideas", "registrar": "/v1/theses", "predictor": "/v1/scores",
          "eventhub": "/v1/events", "desk": "/v1/submissions/none"}


@pytest.fixture(scope="module")
def fhome(world, finn_python):
    if not world.all_up():
        pytest.skip(f"not started: {sorted(world.failed)}")
    fh = world.tmp / "finnread"
    (fh / "secrets").mkdir(parents=True)
    (fh / "config.json").write_text(json.dumps({"bases": {k: world.c[k].base for k in ROUTES}}))      # bases carry no /v1 (finn adds it)
    for k in ROUTES:
        dst = fh / "secrets" / f"{k}.token"
        shutil.copy(world.tokens[k], dst)
        dst.chmod(0o600)
    return fh


def finn_get(python, fh, service, path):
    code = ("import json,sys\nfrom finn.config import Config\nfrom finn.client import Server\n"
            "s=Server(Config(sys.argv[1]))\nr=s.get(sys.argv[2], sys.argv[3])\nprint(json.dumps([r[0], sorted(r[1]) if isinstance(r[1], dict) else None]))\n")
    env = H.base_env(fh)
    env["FINN_HOME"] = str(fh)
    p = subprocess.run([str(python), "-c", code, str(fh), service, path], capture_output=True, text=True, env=env, cwd=str(fh), timeout=60)
    assert p.returncode == 0, H.scrub(p.stderr)[-400:]
    return json.loads(p.stdout.splitlines()[-1])


@pytest.mark.parametrize("service", list(ROUTES))
def test_finn_reads_service(world, finn_python, fhome, service):
    status, keys = finn_get(finn_python, fhome, service, ROUTES[service])
    assert status == (404 if service == "desk" else 200), (service, status)
    assert keys and "as_of" in keys


def test_finn_refuses_a_base_ending_in_v1_and_a_loose_token_file(world, finn_python, fhome):
    cfg = json.loads((fhome / "config.json").read_text())
    bad = fhome.parent / "finnbad"
    (bad / "secrets").mkdir(parents=True, exist_ok=True)
    cfg["bases"]["datafeeder"] += "/v1"
    (bad / "config.json").write_text(json.dumps(cfg))
    shutil.copy(world.tokens["datafeeder"], bad / "secrets" / "datafeeder.token")
    (bad / "secrets" / "datafeeder.token").chmod(0o600)
    code = "import sys\nfrom finn.config import Config\ntry:\n Config(sys.argv[1]).base('datafeeder')\nexcept Exception as e: print('refused')\n"
    env = H.base_env(bad)
    p = subprocess.run([str(finn_python), "-c", code, str(bad)], capture_output=True, text=True, env=env, cwd=str(bad))
    assert p.stdout.strip() == "refused"
