# File: tests/test_task5_ratings.py
# Purpose: unit tests for the Integration Task-5 tools of
# 2026-12-26 (src/finn/mcp_server.py): the read-only ratings MCP
# tools (D-2026-12-26-2/-4/-5, ratings design 2026-12-26) and the
# horizon validation (D-2026-12-26-6 / D85). No daemon, no network:
# a throwaway SQLite ratings store under a tmp DATAFEEDER_HOME.
# Every seeded value is a TEST value, not a recommendation.
"""Task-5 ratings tools + horizon validation (2026-12-26)."""
import json
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from finn import mcp_server as mcp  # noqa: E402

ROWS = [
    # symbol, rating, target, provider, ts (newest first when read)
    ("HPQ", "buy", 120.0, "vendor-a", "2026-12-24T15:00:00Z"),
    ("HPQ", "hold", 110.0, "vendor-b", "2026-12-20T15:00:00Z"),
    ("HPQ", "sell", 95.5, "vendor-a", "2026-12-10T15:00:00Z"),
    ("SPY", "neutral", None, "vendor-a", "2026-12-23T15:00:00Z"),
]
BARS = ["2026-12-24", "2026-12-23", "2026-12-22", "2026-12-21",
        "2026-12-20", "2026-12-19", "2026-12-18", "2026-12-17",
        "2026-12-16", "2026-12-15", "2026-12-14", "2026-12-13",
        "2026-12-12", "2026-12-11", "2026-12-10"]


@pytest.fixture
def store(tmp_path, monkeypatch):
    """A throwaway DataFeeder home with a ratings table + bars."""
    home = tmp_path / "df-home"
    db = home / "instances" / "default" / "market.db"
    db.parent.mkdir(parents=True)
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE ratings (symbol TEXT, rating TEXT, "
                 "target REAL, provider TEXT, ts TEXT)")
    conn.execute("CREATE TABLE bars (symbol TEXT, timeframe TEXT, "
                 "ts TEXT, open REAL, high REAL, low REAL, close REAL, "
                 "volume REAL)")
    conn.executemany("INSERT INTO ratings VALUES (?,?,?,?,?)", ROWS)
    conn.executemany("INSERT INTO bars VALUES (?,?,?,?,?,?,?,?)",
                     [("HPQ", "1d", d, 1, 1, 1, 1, 1) for d in BARS])
    conn.commit()
    conn.close()
    monkeypatch.setenv("DATAFEEDER_HOME", str(home))
    monkeypatch.delenv("DATAFEEDER_INSTANCE", raising=False)
    return db


def call(fn, **kw):
    return json.loads(fn(**kw))


# ------------------------------------------------------------- horizon
@pytest.mark.parametrize("value", ["DAY", "SHORT", "DAY/SHORT", "SWING",
                                   "LONG_TERM", 1, 2, 3, 5, 10, 15])
def test_horizon_accepted(value):
    assert mcp.check_horizon(value) is not None


@pytest.mark.parametrize("value", ["WEEK", "INTRADAY", "day", 4, 7, 20,
                                   365, "", True, 0])
def test_horizon_rejected(value):
    with pytest.raises(mcp.ToolError):
        mcp.check_horizon(value)


def test_horizon_none_is_optional():
    assert mcp.check_horizon(None) is None


def test_horizon_class_sessions():
    assert mcp.HORIZON_CLASSES["DAY"] == (1, 2, 3)
    assert mcp.HORIZON_CLASSES["SWING"] == (5, 10, 15)
    assert mcp.HORIZON_CLASSES["LONG_TERM"] == ()


# ------------------------------------------------------------- ratings
def test_ratings_newest_first(store):
    r = call(mcp.datafeeder_ratings)
    assert r["status"] == "ok"
    assert r["data"]["count"] == 4
    ts = [row["ts"] for row in r["data"]["ratings"]]
    assert ts == sorted(ts, reverse=True)
    assert r["as_of"] == "2026-12-24T15:00:00Z"


def test_ratings_symbol_filter_and_limit(store):
    r = call(mcp.datafeeder_ratings, symbols=["HPQ"], limit=2)
    assert r["data"]["count"] == 2
    assert {row["symbol"] for row in r["data"]["ratings"]} == {"HPQ"}


def test_ratings_vendor_text_only_in_untrusted(store):
    r = call(mcp.datafeeder_ratings, symbols=["SPY"])
    row = r["data"]["ratings"][0]
    assert row["rating"] == "neutral"
    assert set(row["untrusted_text"]) == {"provider", "target"}
    assert "vendor-a" not in json.dumps(
        {k: v for k, v in row.items() if k != "untrusted_text"})


def test_ratings_symbol_counts_and_window(store):
    r = call(mcp.datafeeder_ratings_symbol, symbol="HPQ")
    assert r["status"] == "ok"
    d = r["data"]
    assert d["symbol"] == "HPQ" and d["window"] == "current"
    assert d["counts"]["buy"] == 1 and d["sample_size"] == 1
    r = call(mcp.datafeeder_ratings_symbol, symbol="HPQ", window="30")
    assert r["data"]["sample_size"] == 3
    assert r["data"]["counts"] == {"strong_buy": 0, "buy": 1,
                                   "neutral": 0, "hold": 1,
                                   "sell": 1, "strong_sell": 0}


def test_ratings_symbol_from_to(store):
    r = call(mcp.datafeeder_ratings_symbol, symbol="HPQ",
              from_="2026-12-15", to="2026-12-31")
    assert r["data"]["sample_size"] == 2


def test_ratings_symbol_horizon_validated(store):
    r = call(mcp.datafeeder_ratings_symbol, symbol="HPQ", horizon="DAY")
    assert r["status"] == "ok"
    with pytest.raises(mcp.ToolError):
        mcp.datafeeder_ratings_symbol(symbol="HPQ", horizon="WEEK")


def test_ratings_bad_symbol(store):
    with pytest.raises(mcp.ToolError):
        mcp.datafeeder_ratings_symbol(symbol="not a symbol!")


def test_ratings_unavailable_without_table(tmp_path, monkeypatch):
    home = tmp_path / "empty"
    db = home / "instances" / "default" / "market.db"
    db.parent.mkdir(parents=True)
    sqlite3.connect(db).close()          # store exists, no ratings table
    monkeypatch.setenv("DATAFEEDER_HOME", str(home))
    r = call(mcp.datafeeder_ratings)
    assert r["status"] == "unavailable"
    assert r["data"]["ratings"] == []
    r = call(mcp.datafeeder_ratings_symbol, symbol="HPQ")
    assert r["status"] == "unavailable" and r["data"]["available"] is False


def test_ratings_unavailable_without_store(tmp_path, monkeypatch):
    monkeypatch.setenv("DATAFEEDER_HOME", str(tmp_path / "nowhere"))
    r = call(mcp.datafeeder_ratings, symbols=["HPQ"])
    assert r["status"] == "unavailable" and r["data"]["count"] == 0


def test_store_opened_read_only(store):
    before = store.read_bytes()
    call(mcp.datafeeder_ratings)
    call(mcp.datafeeder_ratings_symbol, symbol="HPQ", window="365")
    assert store.read_bytes() == before


def test_tool_routes_and_exposure():
    assert mcp.TOOL_ROUTES["datafeeder_ratings"] == \
        "/datafeeder/v1/ratings"
    assert mcp.TOOL_ROUTES["datafeeder_ratings_symbol"] == \
        "/datafeeder/v1/ratings/{symbol}"
    assert "proxy-remote" in mcp.EXPOSURE and "mode-l" in mcp.EXPOSURE
