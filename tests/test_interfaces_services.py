"""Layer 1, per component: health, auth, documented read shape, read-only methods, loopback binding.

Components: DataFeeder, NewsFeeder, EventHub, Screener, Registrar-Hub, Predictor, Desk intake (parametrised by the `svc` fixture)."""
import json

import pytest

import harness as H

pytestmark = pytest.mark.interfaces

# Where the design says a write route exists on purpose (EventHub publish/ack, Desk intake POST): the POST check uses another path there.
HAS_POST = {"eventhub": "/v1/events", "desk": "/v1/submissions"}


def tok(world, svc):
    return world.tokens[svc.name]


def test_health_answers(svc):
    r = H.Http(svc.base).get("/v1/health")
    assert r.status == 200
    body = r.json()
    assert isinstance(body, dict)
    assert "as_of" in body, "every response carries as_of"


def test_health_has_quality_field(svc):
    body = H.Http(svc.base).get("/v1/health").json()
    if "quality" not in body and svc.name == "eventhub":
        pytest.xfail("REAL FINDING: EventHub responses carry no `quality` field; design.md IF section: every pull-REST response carries as_of, quality, status")
    assert "quality" in body, f"{svc.name}: no `quality` field on /v1/health"


def test_read_route_without_token_is_401(svc):
    r = H.Http(svc.base).get(svc.spec.read_route)
    assert r.status == 401, r.text[:200]


def test_read_route_with_a_bad_token_is_401(svc, tmp_path):
    f = tmp_path / "bad.tok"
    f.write_text("xx_notatoken_notatoken_notatoken\n")
    assert H.Http(svc.base).get(svc.spec.read_route, f).status == 401


def test_read_route_with_token_has_documented_shape(svc, world):
    r = H.Http(svc.base).get(svc.spec.read_route, tok(world, svc))
    body = r.json()
    assert "as_of" in body, body
    if "quality" not in body and svc.name == "eventhub":
        pytest.xfail("REAL FINDING: EventHub responses carry no `quality` field (design.md: every pull-REST response carries as_of, quality, status)")
    assert "quality" in body, body
    if svc.name == "desk":
        # the intake has no list route: a token reads one submission by id; an unknown id is a 404 with the refusal shape
        assert r.status == 404 and body.get("code"), r.text[:200]
    else:
        assert r.status == 200, r.text[:300]


@pytest.mark.parametrize("method", ["PUT", "PATCH", "DELETE"])
def test_mutating_methods_never_2xx(svc, world, method):
    for t in (None, tok(world, svc)):
        r = H.Http(svc.base).request(method, svc.spec.read_route, t, body={"x": 1})
        assert not (200 <= r.status < 300), f"{svc.name} {method} -> {r.status} (token={'yes' if t else 'no'})"


def test_post_on_read_routes_never_2xx(svc, world):
    if svc.name in HAS_POST:
        # POST is the one write route of these two: other paths still refuse it
        path = "/v1/health"
    else:
        path = svc.spec.read_route
    for t in (None, tok(world, svc)):
        r = H.Http(svc.base).request("POST", path, t, body={"x": 1})
        assert not (200 <= r.status < 300), f"{svc.name} POST {path} -> {r.status}"


def test_post_without_token_is_refused_on_write_routes(svc):
    if svc.name not in HAS_POST:
        pytest.skip("read-only service: covered by test_post_on_read_routes_never_2xx")
    r = H.Http(svc.base).request("POST", HAS_POST[svc.name], None, body={"symbol": "A001"})
    assert r.status == 401


def test_listens_on_loopback_only(svc):
    addrs = H.listening(svc.port)
    assert addrs, f"nothing listening on {svc.port}"
    assert all(a.startswith("127.0.0.1:") for a in addrs), addrs


def test_not_reachable_on_the_lan_address(svc):
    ip = H.lan_address()
    if ip is None:
        pytest.skip("this host has no non-loopback address")
    import socket
    s = socket.socket()
    s.settimeout(2)
    try:
        assert s.connect_ex((ip, svc.port)) != 0, f"{svc.name} accepts connections on {ip}"
    finally:
        s.close()
