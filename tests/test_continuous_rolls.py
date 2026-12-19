"""Stored roll schedules and the second-month series (``price_retrival.continuous``,
board item "Futures continuous series follow-ups"). DB- and IB-free."""
from datetime import date, datetime, timezone

import pytest

from price_retrival import continuous, futures, ohlcv_store

UTC = timezone.utc


def _t(y, m, d, h=15):
    return datetime(y, m, d, h, tzinfo=UTC)


def _contract(sym, expiry, rows):
    """rows: [((y, m, d), close, volume), ...] at 15:00 UTC."""
    return {'symbol': sym, 'stock_id': hash(sym) % 1000, 'expiry': expiry,
            'candles': [(_t(*d), c, c, c, c, v) for d, c, v in rows]}


# Three quarterly contracts; volume hands over H -> M on 03-16 and M -> U on 06-15.
H = _contract('ESH26', date(2026, 3, 20), [((2026, 3, 12), 100, 900), ((2026, 3, 13), 100, 800),
                                           ((2026, 3, 16), 100, 100), ((2026, 3, 17), 100, 50)])
M = _contract('ESM26', date(2026, 6, 19), [((2026, 3, 12), 101, 10), ((2026, 3, 13), 101, 20),
                                           ((2026, 3, 16), 101, 500), ((2026, 3, 17), 101, 600),
                                           ((2026, 6, 11), 120, 900), ((2026, 6, 12), 120, 800),
                                           ((2026, 6, 15), 120, 100)])
U = _contract('ESU26', date(2026, 9, 18), [((2026, 3, 12), 102, 1), ((2026, 3, 16), 102, 2),
                                           ((2026, 3, 17), 102, 3), ((2026, 6, 11), 122, 50),
                                           ((2026, 6, 12), 122, 60), ((2026, 6, 15), 122, 700),
                                           ((2026, 9, 1), 130, 900)])
Z = _contract('ESZ26', date(2026, 12, 18), [((2026, 6, 12), 124, 1), ((2026, 6, 15), 124, 2),
                                           ((2026, 9, 1), 133, 10)])


def test_front_rolls_record_method_and_reuse_stored():
    fr = continuous.front_rolls([H, M, U])
    assert [(r['from'], r['to'], r['method']) for r in fr] == [
        ('ESH26', 'ESM26', 'volume'), ('ESM26', 'ESU26', 'volume')]
    assert fr[0]['roll_ts'] == _t(2026, 3, 16) and fr[0]['ratio'] == pytest.approx(101 / 100)
    stored = {('ESH26', 'ESM26'): {'roll_ts': _t(2026, 3, 13), 'ratio': 1.5, 'method': 'volume'}}
    fr2 = continuous.front_rolls([H, M, U], fixed=stored)
    assert fr2[0]['roll_ts'] == _t(2026, 3, 13) and fr2[0]['ratio'] == 1.5   # reused as is
    assert fr2[1] == fr[1]                                                   # computed


def test_c1_unchanged_by_refactor():
    out = continuous.build_continuous([H, M, U])
    assert [c[0] for c in out['candles']][:2] == [_t(2026, 3, 12), _t(2026, 3, 13)]
    # H's bars scaled by both ratios (101/100 then 122/120); U is the anchor
    assert out['factors']['ESU26'] == 1.0
    assert out['factors']['ESH26'] == pytest.approx((101 / 100) * (122 / 120))
    assert out['rolls'] == out['front_rolls']


def test_c2_follows_c1_dates_one_contract_out():
    out = continuous.build_continuous([H, M, U], depth=2, extra=[Z])
    by_ts = {c[0]: c for c in out['candles']}
    # before the H->M roll, .c2 is M; between the rolls it's U; after, Z
    assert by_ts[_t(2026, 3, 13)][4] == pytest.approx(101 * out['factors']['ESM26'])
    assert by_ts[_t(2026, 3, 16)][4] == pytest.approx(102 * out['factors']['ESU26'])
    assert by_ts[_t(2026, 6, 15)][4] == pytest.approx(124)                  # Z is the anchor
    assert [(r['from'], r['to'], r['method']) for r in out['rolls']] == [
        ('ESM26', 'ESU26', 'follows_c1'), ('ESU26', 'ESZ26', 'follows_c1')]
    assert [r['roll_ts'] for r in out['rolls']] == [r['roll_ts'] for r in out['front_rolls']]
    # ratio at each .c2 join from the last bar both contracts share before it
    assert out['rolls'][0]['ratio'] == pytest.approx(102 / 101)
    assert out['rolls'][1]['ratio'] == pytest.approx(124 / 122)


def test_c2_without_a_contract_beyond_the_front_stops_at_the_last_roll():
    out = continuous.build_continuous([H, M, U], depth=2)
    assert max(c[0] for c in out['candles']) < _t(2026, 6, 15)


def test_depth_validation_and_empty():
    with pytest.raises(ValueError):
        continuous.build_continuous([H], depth=0)
    assert continuous.build_continuous([], depth=2)['candles'] == []


# ---------------------------------------------------------------- DB driver
class _Cur:
    def __init__(self, db):
        self.db, self.rows = db, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        s = ' '.join(sql.split())
        if s.startswith('SELECT f.symbol, t.symbol'):
            self.rows = self.db['stored'].get((params[0], params[1]), [])
        elif s.startswith('DELETE FROM futures_roll'):
            self.db['saved'][params] = []
        elif s.startswith('INSERT INTO futures_roll'):
            self.db['saved'][(params[0], params[1])].append(params)
        else:
            raise AssertionError(s)

    def fetchall(self):
        return list(self.rows)


class _Conn:
    def __init__(self, db):
        self.db, self.commits = db, 0

    def cursor(self):
        return _Cur(self.db)

    def commit(self):
        self.commits += 1


@pytest.fixture
def wired(monkeypatch):
    contracts = {c['stock_id']: c for c in (H, M, U, Z)}
    db = {'stored': {}, 'saved': {}, 'bars': {}}
    monkeypatch.setattr(futures, 'get_front_contract',
                        lambda conn, root, as_of=None: (U['stock_id'], 'ESU26', U['expiry'], 50, 1))
    monkeypatch.setattr(futures, 'get_child_contracts', lambda conn, root: [
        (c['stock_id'], c['symbol'], c['expiry'], 50, 1) for c in (H, M, U, Z)])
    monkeypatch.setattr(futures, 'register_continuous',
                        lambda conn, root, symbol: {'ES.c1': 901, 'ES.c2': 902}[symbol])
    monkeypatch.setattr(ohlcv_store, 'read_bars', lambda conn, sid, bar_size: [
        (sid, *c) for c in contracts[sid]['candles']])

    def upsert(conn, sid, candles, bar_size):
        db['bars'][(sid, bar_size)] = list(candles)
        return len(candles)
    monkeypatch.setattr(ohlcv_store, 'upsert_bars', upsert)
    return db


def test_build_and_store_saves_and_reuses_rolls(wired):
    conn = _Conn(wired)
    r = continuous.build_and_store_continuous(conn, 'ES', bar_size='1 min')
    assert r['symbol'] == 'ES.c1' and r['reused'] == 0 and conn.commits == 1
    saved = wired['saved'][(901, '1 min')]
    assert [(p[2], p[3], p[4], p[7]) for p in saved] == [
        (0, H['stock_id'], M['stock_id'], 'volume'), (1, M['stock_id'], U['stock_id'], 'volume')]
    assert r['contracts'] == ['ESH26', 'ESM26', 'ESU26']          # Z (after the front) left out

    # the next build reuses the stored first roll, even if it differs from the bars
    wired['stored'][('ES.c1', '1 min')] = [('ESH26', 'ESM26', _t(2026, 3, 13), 1.5, 'volume')]
    r2 = continuous.build_and_store_continuous(conn, 'ES', bar_size='1 min')
    assert r2['reused'] == 1 and r2['rolls'][0]['ratio'] == 1.5
    r3 = continuous.build_and_store_continuous(conn, 'ES', bar_size='1 min', recompute_rolls=True)
    assert r3['reused'] == 0 and r3['rolls'][0]['ratio'] == pytest.approx(1.01)


def test_build_and_store_c2(wired):
    conn = _Conn(wired)
    r = continuous.build_and_store_continuous(conn, 'ES', bar_size='1 min', depth=2)
    assert r['symbol'] == 'ES.c2' and r['depth'] == 2
    assert [p[7] for p in wired['saved'][(902, '1 min')]] == ['follows_c1', 'follows_c1']
    assert (901, '1 min') in wired['saved']                       # .c1 schedule saved alongside
    assert max(c[0] for c in wired['bars'][(902, '1 min')]) == _t(2026, 9, 1)   # Z's last bar


def test_thin_deferred_coverage_is_reported_and_not_stored(wired, monkeypatch):
    thin_u = dict(U, candles=[c for c in U['candles'] if c[0] >= _t(2026, 6, 15)])
    contracts = {c['stock_id']: c for c in (H, M, thin_u, Z)}
    monkeypatch.setattr(ohlcv_store, 'read_bars', lambda conn, sid, bar_size: [
        (sid, *c) for c in contracts[sid]['candles']])
    conn = _Conn(wired)
    r = continuous.build_and_store_continuous(conn, 'ES', bar_size='1 min', depth=2)
    assert r['stored'] is False and 'fetch the deferred contracts' in r['reason']
    assert (902, '1 min') not in wired['saved'] and (902, '1 min') not in wired['bars']
    window = next(w for w in r['coverage'] if w['symbol'] == 'ESU26')
    assert window['coverage'] == 0.0
    assert any(x['method'] == 'no_overlap' for x in r['rolls'])
