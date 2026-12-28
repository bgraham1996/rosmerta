"""A lost Gateway connection is an error that gets retried, not "no data".

On 2026-12-27 the Gateway's nightly restart hit mid-refresh: six stocks came
back ``empty`` and the prices step still reported success.
"""

from datetime import datetime, timezone

import pytest
from click.testing import CliRunner
from ib_insync import BarData

import main as cli_main
from price_retrival import bulk_fetch as bf
from price_retrival import ib_api
from workflows.refresh_data import update_core as wf


class FakeIB:
    """``replies``: one per request; an exception is raised, ``"drop"`` disconnects."""

    def __init__(self, replies=(), up=True, known=True):
        self.replies, self.up, self.known = list(replies), up, known

    def isConnected(self):
        return self.up

    def connect(self, *a, **kw):
        raise ConnectionRefusedError("Connect call failed")

    def disconnect(self):
        self.up = False

    def sleep(self, *_):
        pass

    def qualifyContracts(self, contract):
        contract.exchange = "SMART"
        return [contract] if self.known else []

    def reqHistoricalData(self, contract, **kw):
        reply = self.replies.pop(0) if self.replies else []
        if isinstance(reply, Exception):
            self.up = False
            raise reply
        if reply == "drop":
            self.up = False
            return []
        return reply


def bar(day):
    return BarData(date=datetime(2026, 12, day, 15, tzinfo=timezone.utc),
                   open=1.0, high=1.0, low=1.0, close=1.0, volume=1)


def fetch(monkeypatch, ib, start="2026-12-21"):
    monkeypatch.setattr(ib_api, "IB", lambda: ib)
    return bf._fetch_single_ticker("T", "USD", start, "2026-12-25", None, "h", 1, "SMART")


@pytest.mark.parametrize("ib", [
    FakeIB([ConnectionError("Socket disconnect")]),     # dropped mid-request
    FakeIB(["drop"]),                                   # request came back empty instead
    FakeIB(up=False),                                   # already gone: connecting is refused
])
def test_a_lost_connection_is_an_error_worth_retrying(monkeypatch, ib):
    r = fetch(monkeypatch, ib)
    assert r.status == "error" and r.connection_lost and r.error


def test_a_drop_part_way_keeps_nothing(monkeypatch):
    # The newest chunk arrived, an older one didn't: saving it would leave a hole
    # that the next incremental fetch starts after.
    r = fetch(monkeypatch, FakeIB([[bar(1)], "drop"]), start="2026-06-01")
    assert r.status == "error" and r.records == 0 and r.connection_lost


def test_no_bars_is_still_empty(monkeypatch):
    r = fetch(monkeypatch, FakeIB())
    assert r.status == "empty" and not r.connection_lost


def test_an_unknown_ticker_is_an_error_but_not_retried(monkeypatch):
    r = fetch(monkeypatch, FakeIB(known=False))
    assert r.status == "error" and "doesn't recognise T" in r.error and not r.connection_lost


def test_a_fetcher_forgets_the_last_error(monkeypatch):
    f = ib_api.IBStockDataFetcher(db_config=None)
    f.ib = FakeIB(["drop"])
    assert f.get_hourly_bars("T", "2026-12-21", "2026-12-25") is None and f.connection_lost
    f.ib = FakeIB([[bar(22)]])
    assert len(f.get_hourly_bars("T", "2026-12-21", "2026-12-25")) == 1
    assert f.last_error is None and not f.connection_lost


def test_cli_fetch_price_fails_loudly(monkeypatch):
    monkeypatch.setattr(ib_api, "IB", lambda: FakeIB(up=False))
    out = CliRunner().invoke(cli_main.cli, ["--no-log-file", "fetch", "price", "T", "-s", "2026-12-21", "--no-db"])
    assert out.exit_code == 1 and "Could not fetch T" in out.output


# ------------------------------------------------------- the refresh's retry
class Conn:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass

    def close(self):
        pass


@pytest.fixture
def refresh(monkeypatch):
    """Run ``wf.main`` with scripted results per symbol and Gateway states."""
    def run(script, gateway):
        calls, clock, states = [], [0.0], list(gateway)

        def fake_fetch(symbol, **kw):
            calls.append(symbol)
            status, lost = script[symbol].pop(0)
            return bf.FetchResult(symbol, status, 1 if status == "success" else 0,
                                  error=None if status == "success" else "x", connection_lost=lost)

        def status():
            return {"ok": states.pop(0) if len(states) > 1 else states[0],
                    "host": "h", "port": 1, "error": "down", "account_type": "live", "accounts": 1,
                    "server_version": 1, "clock_skew_s": 0, "latency_ms": 1}
        monkeypatch.setattr(wf, "_fetch_single_ticker", fake_fetch)
        monkeypatch.setattr(wf, "gateway_status", status)
        monkeypatch.setattr(wf, "get_db_config", dict)
        monkeypatch.setattr(wf.db, "connect", lambda **kw: Conn())
        monkeypatch.setattr(wf, "get_watchlist_tickers", lambda c, name: [
            {"symbol": s, "currency": "USD", "exchange": "SMART"} for s in script])
        monkeypatch.setattr(wf, "get_last_price_dates", lambda *a, **kw: {})
        monkeypatch.setattr(wf.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
        monkeypatch.setattr(wf.time, "monotonic", lambda: clock[0])
        return {r.symbol: r.status for r in wf.main()}, calls, clock[0]
    return run


OK, LOST, BAD = ("success", False), ("error", True), ("error", False)


def test_dropped_tickers_are_fetched_once_the_gateway_is_back(refresh):
    out, calls, _ = refresh({"S": [OK], "T": [LOST, OK], "V": [LOST, OK], "ZZ": [BAD]},
                            gateway=[False, False, True])
    assert out == {"S": "success", "T": "success", "V": "success", "ZZ": "error"}
    assert calls == ["S", "T", "V", "ZZ", "T", "V"]        # only the dropped ones, once


def test_a_gateway_that_stays_down_leaves_errors(refresh):
    out, calls, waited = refresh({"S": [OK], "T": [LOST]}, gateway=[False])
    assert out == {"S": "success", "T": "error"} and calls == ["S", "T"]
    assert waited <= wf.GATEWAY_WAIT + wf.GATEWAY_POLL + wf.DELAY


def test_no_waiting_when_nothing_was_lost(refresh):
    assert refresh({"S": [OK], "ZZ": [BAD]}, gateway=[False])[2] == wf.DELAY
