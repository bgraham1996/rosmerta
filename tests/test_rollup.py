"""Hourly futures bars rolled up from finer ones (design futures-analysis.md D2)."""
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
from click.testing import CliRunner

import main
from price_retrival import continuous, futures, ohlcv_store, rollup
from utils.bars import resample_ohlcv

T0 = datetime(2026, 1, 11, 23, tzinfo=timezone.utc)          # Sunday evening open


def _minutes(n, start=T0, first=100.0):
    return [(start + timedelta(minutes=i), first + i, first + i + 2, first + i - 2,
             first + i + 1, 10) for i in range(n)]


def test_roll_up_takes_first_open_last_close_and_sums_volume():
    # out of order on purpose; the third hour is partial, a fourth has no bars at all
    bars = _minutes(150) + _minutes(1, T0 + timedelta(hours=4), first=500.0)
    out = rollup.roll_up_candles(bars[::-1])
    assert out[0] == (T0, 100.0, 161.0, 98.0, 160.0, 600)
    assert [(c[0] - T0) // timedelta(hours=1) for c in out] == [0, 1, 2, 4]
    assert out[2][5] == 300 and out[3][1:] == (500.0, 502.0, 498.0, 501.0, 10)
    assert rollup.roll_up_candles([]) == []


@pytest.mark.parametrize('rule', ['B', 'W-FRI', 'BME'])
def test_days_from_hours_match_days_from_minutes(rule):
    cols = ['timestamp', 'open', 'high', 'low', 'close', 'volume']
    minutes = _minutes(3 * 24 * 60)
    a, b = (resample_ohlcv(pd.DataFrame(c, columns=cols), rule, sec_type='CONTFUT')
            for c in (minutes, rollup.roll_up_candles(minutes)))
    assert (a[cols].values == b[cols].values).all()


@pytest.fixture
def es(db, monkeypatch):
    """ES with a stored minute series, one contract with bars and one without."""
    db.stocks.update({'ES': (900, 'ES'), 'ES.c1': (901, 'ES.c1'), 'ESH26': (902, 'ESH26'),
                      'ESM26': (903, 'ESM26')})
    db.stock_rows.update({
        902: dict(symbol='ESH26', expiry='2026-03-20', multiplier=50, parent_stock_id=900),
        903: dict(symbol='ESM26', expiry='2026-06-18', multiplier=50, parent_stock_id=900)})
    for sid in (901, 902):
        db.prices[sid] = [(sid, c[0], '1 min', *c[1:]) for c in _minutes(120)]
    monkeypatch.setattr(ohlcv_store, '_execute_values',
                        lambda cur, sql, records: db.apply_price_upsert(records))
    # the shared fake ignores date bounds, so apply the end bound here
    real = ohlcv_store.read_bars
    monkeypatch.setattr(ohlcv_store, 'read_bars', lambda conn, sid, bar_size='1 hour', end=None: [
        r for r in real(conn, sid, bar_size=bar_size) if end is None or r[1] <= end])
    db.saved = []
    monkeypatch.setattr(continuous, 'load_rolls', lambda conn, sym, size: {
        ('ESH26', 'ESM26'): {'roll_ts': T0, 'ratio': 1.01, 'method': 'volume'}})
    monkeypatch.setattr(continuous, 'save_rolls',
                        lambda conn, sid, size, rolls, ids: db.saved.append((sid, size, rolls, ids)))
    return db


def test_roll_up_root_covers_the_series_and_its_contracts(es):
    conn = es.conn()
    assert rollup.roll_up_root(conn, 'ES', 'ES.c1') == {'ES.c1': 2, 'ESH26': 2}
    first = {sid: ohlcv_store.read_bars(conn, sid) for sid in (901, 902)}
    assert first[901][0][1:] == (T0, 100.0, 161.0, 98.0, 160.0, 600)
    assert len(ohlcv_store.read_bars(conn, 901, bar_size='1 min')) == 120     # source untouched
    sid, size, rolls, ids = es.saved[0]
    assert (sid, size, ids) == (901, '1 hour', {'ESH26': 902, 'ESM26': 903})
    assert rolls == [{'from': 'ESH26', 'to': 'ESM26', 'roll_ts': T0, 'ratio': 1.01,
                      'method': 'volume'}]
    rollup.roll_up_root(conn, 'ES', 'ES.c1')                                   # a rerun
    assert {sid: ohlcv_store.read_bars(conn, sid) for sid in (901, 902)} == first


def test_a_rescaled_series_replaces_every_hour(es):
    conn = es.conn()
    rollup.roll_up_root(conn, 'ES', 'ES.c1')
    es.prices[901] = [r if r[2] == '1 hour' else (*r[:3], *(p * 1.5 for p in r[3:7]), r[7])
                      for r in es.prices[901]]
    rollup.roll_up_root(conn, 'ES', 'ES.c1')
    assert [r[5] for r in ohlcv_store.read_bars(conn, 901)] == [160.0 * 1.5, 220.0 * 1.5]


def test_older_hourly_bars_in_the_series_stop_it(es):
    early = (901, T0 - timedelta(days=30), '1 hour', 90.0, 90.0, 90.0, 90.0, 1)
    es.prices[901].append(early)
    with pytest.raises(ValueError, match='false price jump'):
        rollup.roll_up_root(es.conn(), 'ES', 'ES.c1')
    assert all(r[2] == '1 min' or r == early for r in es.prices[901])
    assert all(r[2] == '1 min' for r in es.prices[902])                        # nothing half done


def test_bad_requests(es):
    with pytest.raises(ValueError, match='already hourly'):
        rollup.roll_up_root(es.conn(), 'ES', 'ES.c1', source='1 hour')
    with pytest.raises(ValueError, match='no stored series'):
        rollup.roll_up_root(es.conn(), 'ES', 'ES.c9')


@pytest.mark.parametrize('args,stored,rolled', [
    (['--bar-size', '1 min'], True, True),
    (['--bar-size', '1 min', '--no-hourly'], True, False),
    ([], True, False),                                         # hourly: nothing to roll up
    (['--bar-size', '1 min', '--depth', '2'], False, False),   # too thin, so not stored
])
def test_cli_rolls_up_last(monkeypatch, args, stored, rolled):
    import psycopg2
    calls = []

    class Conn:
        def close(self):
            pass
    monkeypatch.setattr(psycopg2, 'connect', lambda **k: Conn())
    monkeypatch.setattr(main, 'get_db_config', lambda *a, **k: {})
    monkeypatch.setattr(continuous, 'build_and_store_continuous', lambda *a, **k: {
        'symbol': 'ES.c1', 'bars': 120, 'contracts': ['ESH26'], 'rolls': [], 'reused': 0,
        'stored': stored, 'reason': 'thin', 'coverage': []})
    monkeypatch.setattr(rollup, 'roll_up_root', lambda conn, root, symbol, source: calls.append(
        (root, symbol, source)) or {'ES.c1': 2, 'ESH26': 3})
    out = CliRunner().invoke(main.cli, ['--no-log-file', 'futures', 'continuous', 'es', *args])
    assert out.exit_code == 0, out.output
    assert calls == ([('ES', 'ES.c1', '1 min')] if rolled else [])
    assert ('Hourly bars' in out.output) == rolled
