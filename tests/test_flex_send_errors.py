"""Flex SendRequest errors that waiting can't fix must fail at once, with the fix.

Regression (2026-12-17): the scheduled refresh got "Token has expired." and
retried it 7 times over ~10 minutes, as if it were the soft throttle. That
risked a lockout, and the run log only said "Flex download failed (see log
above)". Now expired/invalid tokens, a bad query id and a lockout raise on the
first response, ``last_error`` carries the reason, and the soft throttle still
retries.
"""

import io

import pytest

from price_retrival import trades_api
from price_retrival.trades_api import IBTradesFetcher, _fatal_flex_error


def _fail(code, message):
    return (f"<FlexStatementResponse><Status>Fail</Status><ErrorCode>{code}</ErrorCode>"
            f"<ErrorMessage>{message}</ErrorMessage></FlexStatementResponse>").encode()


@pytest.fixture
def fake_send(monkeypatch):
    """Serve a fixed SendRequest response; count calls and sleeps (no network)."""
    calls = {"urlopen": 0, "sleeps": []}

    def install(body):
        def fake_urlopen(url, timeout=None):
            calls["urlopen"] += 1
            return io.BytesIO(body)
        monkeypatch.setattr(trades_api, "urlopen", fake_urlopen)
        monkeypatch.setattr(trades_api.time, "sleep", lambda s: calls["sleeps"].append(s))
        return calls
    return install


@pytest.mark.parametrize("code,message,hint", [
    ("1012", "Token has expired.", "new Flex Web Service token"),
    ("1015", "Token is invalid.", "IB_FLEX_TOKEN"),
    ("1014", "Query is invalid.", "IB_FLEX_TRADES_QUERY_ID"),
    ("1018", "Too many requests have been made from this token.", "wait ~15 min"),
])
def test_fatal_errors_are_not_retried(fake_send, code, message, hint):
    calls = fake_send(_fail(code, message))
    f = IBTradesFetcher(token="t", query_id="q", db_config=None)
    with pytest.raises(RuntimeError) as e:
        f._download_flex_report()
    assert calls["urlopen"] == 1 and calls["sleeps"] == []
    assert message in str(e.value) and hint in str(e.value)


def test_download_trades_records_the_reason(fake_send):
    fake_send(_fail("1012", "Token has expired."))
    f = IBTradesFetcher(token="t", query_id="q", db_config=None)
    assert f.download_trades() is None
    assert "Token has expired." in f.last_error
    assert "IB_FLEX_TOKEN" in f.last_error


def test_soft_throttle_still_retries(fake_send):
    calls = fake_send(_fail("1001", "Statement could not be generated at this time. "
                                    "Please try again shortly."))
    f = IBTradesFetcher(token="t", query_id="q", db_config=None)
    with pytest.raises(RuntimeError, match="still failing"):
        f._download_flex_report()
    assert calls["urlopen"] == len(trades_api._FLEX_SEND_BACKOFF) + 1
    assert calls["sleeps"] == list(trades_api._FLEX_SEND_BACKOFF)


def test_only_the_soft_throttle_is_flagged_as_throttled(fake_send):
    f = IBTradesFetcher(token="t", query_id="q", db_config=None)
    fake_send(_fail("1001", "Statement could not be generated at this time."))
    assert f.download_trades() is None and f.throttled
    fake_send(_fail("1012", "Token has expired."))
    assert f.download_trades() is None and not f.throttled
    fake_send(b"not xml")                                    # a network/parse failure
    assert f.download_trades() is None and not f.throttled


def test_matching_by_code_or_message():
    assert _fatal_flex_error("1012", "") is not None
    assert _fatal_flex_error(None, "Token has expired.") is not None
    assert _fatal_flex_error("1001", "Statement could not be generated") is None
    assert _fatal_flex_error(None, None) is None
