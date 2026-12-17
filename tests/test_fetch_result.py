"""``FetchResult``: a successful fetch's source lives in ``source``, never ``error``.

``bulk_fetch_dividends`` used to put ``"source: ib_adjusted"`` in ``error`` so the
results table showed it, which made successful fetches look like they carried an
error. ``get_dividends`` is monkeypatched, so no IB Gateway or DB is needed.
"""

import pytest

from price_retrival import bulk_fetch, dividends_api
from price_retrival.bulk_fetch import FetchResult


def test_note_prefers_error_then_source():
    assert FetchResult('A', 'error', 0, error='boom').note == 'boom'
    assert FetchResult('A', 'skipped', 0, error='Fetched within last 7 days').note == (
        'Fetched within last 7 days')
    assert FetchResult('A', 'success', 3, source='ib_adjusted').note == 'source: ib_adjusted'
    assert FetchResult('A', 'success', 3).note == ''


@pytest.fixture
def fake_dividends(monkeypatch):
    def fake(ticker, **kwargs):
        if ticker == 'BOOM':
            raise RuntimeError('gateway down')
        if ticker == 'NONE':
            return [], 'ib_adjusted'
        return [object(), object()], 'ib_adjusted'
    monkeypatch.setattr(dividends_api, 'get_dividends', fake)


def test_bulk_dividends_source_not_in_error(fake_dividends):
    tickers = [{'symbol': s} for s in ('PFE', 'NONE', 'BOOM')]
    ok, empty, err = bulk_fetch.bulk_fetch_dividends(tickers, db_config=None, delay=0)

    assert (ok.status, ok.records, ok.source, ok.error) == ('success', 2, 'ib_adjusted', None)
    assert ok.note == 'source: ib_adjusted'
    assert (empty.status, empty.source, empty.error) == ('empty', None, 'No dividend data found')
    assert (err.status, err.source, err.error) == ('error', None, 'gateway down')
