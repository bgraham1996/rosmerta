"""Catching a rescaled price history (``price_retrival/price_basis.py``) and
replacing it through ``IBStockDataFetcher.get_hourly_bars``. No IB, no DB."""
from datetime import datetime, timedelta, timezone

import pytest
from ib_insync import BarData

from price_retrival import ib_api, price_basis as pb
from price_retrival.bulk_fetch import FetchResult

T0 = datetime(2026, 1, 5, 15, tzinfo=timezone.utc)


def bars(prices, start=0, scale=1.0, volume=100):
    return [(T0 + timedelta(days=start + i), p * scale, p * scale + 1, p * scale - 1, p * scale,
             int(volume / scale)) for i, p in enumerate(prices)]


# ------------------------------------------------------------------ the check
def test_same_scale_and_no_overlap_are_none():
    assert pb.basis_factor(bars([10, 11]), bars([10, 11])) is None
    assert pb.basis_factor(bars([10, 11]), bars([10, 11], start=5)) is None
    assert pb.basis_factor([], bars([10])) is None


@pytest.mark.parametrize('scale', [5.571, 2.0, 0.1, 1.02])
def test_steady_ratio_is_the_factor(scale):
    assert pb.basis_factor(bars([10, 11, 12], scale=scale), bars([10, 11, 12])) == pytest.approx(scale)


def test_corrections_are_not_a_rescaling():
    old = bars([10, 11, 12])
    assert pb.basis_factor(old, bars([10, 11, 12.5])) is None       # one bar corrected
    assert pb.basis_factor(old, bars([11, 11.5, 14])) is None        # ratios disagree


def test_an_unfinished_last_bar_does_not_matter():
    """Its close, high and low move until it ends; its open doesn't."""
    old = bars([10, 11])
    t, o, *_ = old[-1]
    old[-1] = (t, o, 99.0, 1.0, 50.0, 1)
    assert pb.basis_factor(old, bars([10, 11])) is None


# --------------------------------------------------------------- the rebuild
def test_bars_ib_no_longer_returns_are_rescaled():
    stored = bars([10] * 60, scale=5.0)
    out, rescaled = pb.rebuilt_candles(stored, [c for c in bars([10] * 61) if c[0] != stored[7][0]])
    assert rescaled == 1 and len(out) == 61
    assert out[7][0] == stored[7][0] and out[7][4] == 10.0 and out[7][5] == 100


def test_incomplete_refetch_is_refused():
    with pytest.raises(ValueError, match='only 5 of 10'):
        pb.rebuilt_candles(bars([10] * 10), bars([10] * 5))


def test_backup_never_overwrites(tmp_path):
    a = pb.write_backup(tmp_path / 'x', 'A', bars([1]))
    b = pb.write_backup(tmp_path / 'x', 'A', bars([2]))
    assert a != b and a.read_text() != b.read_text()


# --------------------------------------------------------- through the fetcher
def _bar(c):
    return BarData(date=c[0], open=c[1], high=c[2], low=c[3], close=c[4], volume=c[5])


class _IB:
    """Returns the bars of ``history`` inside each requested window."""

    def __init__(self, history):
        self.history, self.requests = history, 0

    def isConnected(self):
        return True

    def qualifyContracts(self, contract):
        contract.exchange = 'SMART'
        return [contract]

    def reqHistoricalData(self, contract, endDateTime, durationStr, **kw):
        self.requests += 1
        lo = endDateTime - timedelta(days=int(durationStr.split()[0]))
        return [_bar(c) for c in self.history if lo < c[0] <= endDateTime]

    def sleep(self, *_):
        pass

    def disconnect(self):
        pass


class _Conn:
    closed = False

    def close(self):
        pass

    def rollback(self):
        pass


@pytest.fixture
def fetcher(monkeypatch):
    f = ib_api.IBStockDataFetcher(db_config={'dbname': 'x'})
    f.db_conn, f.db = _Conn(), {}
    monkeypatch.setattr(f, '_get_or_create_stock', lambda *a: 1)
    monkeypatch.setattr(f, '_log_fetch', lambda *a, **k: None)
    monkeypatch.setattr(ib_api, 'read_bars', lambda conn, sid, size, start=None, end=None: [
        (sid, *f.db[t]) for t in sorted(f.db)
        if (start is None or t >= start) and (end is None or t <= end)])

    def upsert(conn, sid, candles, bar_size):
        f.db.update({c[0]: c for c in candles})
        return len(candles)
    monkeypatch.setattr(ib_api, 'upsert_bars', upsert)
    return f


def fetch(f):
    last = max(f.db).date()
    return f.get_hourly_bars('AAA', last.isoformat(), (last + timedelta(days=5)).isoformat())


def test_rescaled_history_is_replaced_and_backed_up(fetcher, tmp_path, monkeypatch):
    monkeypatch.setenv('ROSMERTA_LOG_DIR', str(tmp_path))
    old = bars([10] * 40, scale=5.571)
    fetcher.db = {c[0]: c for c in old}
    fetcher.ib = _IB(bars([10] * 43))
    fetch(fetcher)
    assert [c[4] for _, c in sorted(fetcher.db.items())] == [10] * 43
    assert 'rescaled its history by 5.57' in fetcher.last_rebase
    (backup,) = (tmp_path / 'price_basis').iterdir()
    assert len(backup.read_text().splitlines()) == 41 and backup.name.startswith('AAA_1hour_')


def test_ordinary_fetch_makes_no_extra_request(fetcher):
    fetcher.db = {c[0]: c for c in bars([10] * 40)}
    fetcher.ib = _IB(bars([10] * 43))
    fetch(fetcher)
    assert fetcher.ib.requests == 1 and fetcher.last_rebase is None and len(fetcher.db) == 43


def test_incomplete_refetch_saves_nothing_so_the_next_run_sees_it(fetcher):
    old = bars([10] * 40, scale=2.0)
    fetcher.db = {c[0]: c for c in old}
    fetcher.ib = _IB(bars([10] * 43)[30:])                    # IB returns only recent bars
    with pytest.raises(RuntimeError, match='no bars saved'):
        fetch(fetcher)
    assert sorted(fetcher.db.values()) == old


def test_result_note_and_refresh_step(monkeypatch):
    from workflows.refresh_data import scheduled, update_core
    r = FetchResult('AAA', 'success', 5, rebase='IB rescaled its history by 2.0')
    assert r.note == 'IB rescaled its history by 2.0'
    monkeypatch.setattr(update_core, 'main', lambda stock_list, bar_size: [r])
    step = scheduled.step_prices(('core',))
    assert step.status == scheduled.OK and 'rescaled: AAA: IB rescaled' in step.detail
