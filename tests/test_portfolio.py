"""Portfolio analytics (``data_models.portfolio``): FIFO, P&L, dividends, stats.

DB-free: hand-built trades with known answers (the cases listed in
``project/design/portfolio-analytics.md``) and a stub connection for the
``Portfolio`` class.
"""
from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import pytest

from data_models import portfolio as pf


def _dt(s):
    return pd.Timestamp(s, tz='UTC')


def _trades(rows):
    """rows: (trade_id, symbol, side, qty, price, 'YYYY-MM-DD HH:MM')"""
    df = pd.DataFrame(rows, columns=pf.TRADE_COLUMNS)
    df['dt'] = pd.to_datetime(df['dt'], utc=True)
    return df


# ------------------------------------------------------------------ FIFO
def test_partial_exit_closes_oldest_shares_first():
    t = _trades([(1, 'A', 'BUY', 20, 10.0, '2026-01-05 15:00'),
                 (2, 'A', 'BUY', 4, 12.0, '2026-01-06 15:00'),
                 (3, 'A', 'SELL', 10, 15.0, '2026-02-04 15:00')])
    open_lots, closed, unmatched = pf.fifo_match(t)
    assert len(closed) == 1 and closed.loc[0, 'realized'] == pytest.approx(50.0)
    assert closed.loc[0, 'hold_days'] == pytest.approx(30.0)
    assert open_lots[['qty', 'price']].values.tolist() == [[10.0, 10.0], [4.0, 12.0]]
    assert unmatched.empty


def test_full_liquidation_across_lots_splits_the_sell():
    t = _trades([(1, 'A', 'BUY', 5, 10.0, '2026-01-05 15:00'),
                 (2, 'A', 'BUY', 5, 20.0, '2026-01-10 15:00'),
                 (3, 'A', 'SELL', 10, 18.0, '2026-01-20 15:00')])
    open_lots, closed, _ = pf.fifo_match(t)
    assert open_lots.empty
    assert closed['realized'].tolist() == pytest.approx([40.0, -10.0])
    assert closed['open_trade_id'].tolist() == [1, 2] and closed['close_trade_id'].tolist() == [3, 3]
    assert closed['hold_days'].tolist() == pytest.approx([15.0, 10.0])


def test_same_second_split_fills_match_in_trade_id_order():
    t = _trades([(11, 'A', 'BUY', 3, 10.0, '2026-01-05 15:00'),
                 (10, 'A', 'BUY', 2, 11.0, '2026-01-05 15:00'),
                 (12, 'A', 'SELL', 2, 12.0, '2026-01-07 15:00')])
    _, closed, _ = pf.fifo_match(t)
    assert closed['open_trade_id'].tolist() == [10]        # lower trade_id first


def test_orphan_sell_is_reported_not_invented():
    t = _trades([(1, 'KKK', 'SELL', 7, 60.0, '2026-03-20 18:42'),
                 (2, 'A', 'BUY', 5, 10.0, '2026-04-01 15:00'),
                 (3, 'A', 'SELL', 8, 12.0, '2026-04-02 15:00')])
    open_lots, closed, unmatched = pf.fifo_match(t)
    assert unmatched[['symbol', 'qty']].values.tolist() == [['KKK', 7.0], ['A', 3.0]]
    assert closed['realized'].sum() == pytest.approx(10.0)  # only the 5 matched shares
    assert open_lots.empty


def test_opening_lot_is_matched_and_flagged_synthetic():
    t = _trades([(1, 'KKK', 'SELL', 7, 70.0, '2026-03-20 18:42')])
    opening = pd.DataFrame({'symbol': ['KKK'], 'qty': [10], 'price': [60.0],
                            'dt': [pd.Timestamp('2026-01-01')]})
    open_lots, closed, unmatched = pf.fifo_match(t, opening)
    assert unmatched.empty and bool(closed.loc[0, 'synthetic_open'])
    assert closed.loc[0, 'realized'] == pytest.approx(70.0)
    assert open_lots.loc[0, 'qty'] == 3 and bool(open_lots.loc[0, 'synthetic'])


# -------------------------------------------------------------- dividends
def test_dividend_entitlement_at_the_ex_date_edges():
    t = _trades([(1, 'D', 'BUY', 10, 50.0, '2026-03-02 15:00'),   # before ex 03-10 → entitled
                 (2, 'D', 'BUY', 5, 50.0, '2026-03-10 15:00'),    # on ex-date → not entitled
                 (3, 'D', 'SELL', 4, 55.0, '2026-06-10 15:00'),   # sold ON ex 06-10 → entitled
                 (4, 'D', 'SELL', 3, 56.0, '2026-09-01 15:00')])  # sold before ex 09-10 → not
    divs = pd.DataFrame({'symbol': ['D'] * 3,
                         'ex_date': [date(2026, 3, 10), date(2026, 6, 10), date(2026, 9, 10)],
                         'amount': [1.0, 1.0, 1.0]})
    open_lots, closed, _ = pf.fifo_match(t)
    ol, cl, ev = pf.attach_dividends(open_lots, closed, divs, _dt('2026-12-01'))
    # Slice 1: 4 of lot 1, held 03-02..06-10 → ex 03-10 and 06-10 → 8
    # Slice 2: 3 of lot 1, held 03-02..09-01 → 03-10, 06-10 → 6
    assert cl['dividends'].tolist() == pytest.approx([8.0, 6.0])
    # Open: 3 left of lot 1 → 3 ex-dates = 9; lot 2 (5 shares, bought on 03-10) → 06-10, 09-10 = 10
    assert ol['dividends'].tolist() == pytest.approx([9.0, 10.0])
    assert ev['income'].sum() == pytest.approx(33.0)
    assert cl.loc[0, 'total_return_pct'] == pytest.approx((4 * 5 + 8) / (4 * 50))


def test_dividends_after_as_of_are_ignored():
    t = _trades([(1, 'D', 'BUY', 10, 50.0, '2026-03-02 15:00')])
    divs = pd.DataFrame({'symbol': ['D'], 'ex_date': [date(2026, 12, 10)], 'amount': [1.0]})
    ol, _, _ = pf.attach_dividends(*pf.fifo_match(t)[:2], divs, _dt('2026-12-01'))
    assert ol['dividends'].tolist() == [0.0]


# ------------------------------------------------------ holdings & stats
def test_holdings_unrealized_and_missing_price():
    t = _trades([(1, 'A', 'BUY', 10, 10.0, '2026-01-05 15:00'),
                 (2, 'A', 'BUY', 10, 20.0, '2026-01-06 15:00'),
                 (3, 'OOO', 'BUY', 30, 40.0, '2026-08-01 15:00')])
    open_lots = pf.fifo_match(t)[0]
    px = pd.DataFrame({'symbol': ['A'], 'close': [18.0], 'ts': [_dt('2026-12-11 20:00')]})
    h = pf.holdings(open_lots, px).set_index('symbol')
    assert h.loc['A', 'avg_cost'] == pytest.approx(15.0)
    assert h.loc['A', 'unrealized'] == pytest.approx(60.0)
    assert h.loc['A', 'lots'] == 2 and not h.loc['A', 'price_missing']
    assert np.isnan(h.loc['OOO', 'unrealized']) and h.loc['OOO', 'price_missing']


def test_performance_stats_and_realized_summary():
    t = _trades([(1, 'A', 'BUY', 10, 10.0, '2026-01-05 15:00'),
                 (2, 'A', 'SELL', 10, 12.0, '2026-01-15 15:00'),    # +20, 10 days
                 (3, 'B', 'BUY', 10, 20.0, '2026-02-01 15:00'),
                 (4, 'B', 'SELL', 10, 19.0, '2026-02-21 15:00'),    # −10, 20 days
                 (5, 'C', 'BUY', 5, 10.0, '2026-02-01 15:00'),
                 (6, 'C', 'SELL', 5, 14.0, '2026-03-03 15:00')])    # +20, 30 days
    _, closed, _ = pf.fifo_match(t)
    closed['dividends'] = [0.0, 0.0, 5.0]
    s = pf.performance_stats(closed)
    assert (s['slices'], s['wins'], s['losses']) == (3, 2, 1)
    assert s['win_rate'] == pytest.approx(2 / 3)
    assert s['payoff_ratio'] == pytest.approx(20 / 10)
    assert s['median_hold_days'] == pytest.approx(20.0)
    assert s['realized'] == pytest.approx(30.0) and s['cost'] == pytest.approx(350.0)
    assert s['total_return_pct'] == pytest.approx(35 / 350)
    assert s['best'].startswith('C +40.0%') and s['worst'].startswith('B -5.0%')
    by_month = pf.realized_summary(closed, 'month').set_index('month')
    assert by_month.loc['2026-02', 'realized'] == pytest.approx(-10.0)
    assert by_month.loc['2026-03', 'dividends'] == pytest.approx(5.0)
    assert pf.realized_summary(closed, 'total').loc[0, 'realized'] == pytest.approx(30.0)
    with pytest.raises(ValueError):
        pf.realized_summary(closed, 'year')
    assert pf.performance_stats(closed.iloc[0:0]) == {'slices': 0}
    # nothing closed yet (an as_of before the first sell): empty, not an error
    for by in ('symbol', 'month', 'total'):
        empty = pf.realized_summary(pf.fifo_match(t.iloc[0:1])[1], by)
        assert empty.empty and by in empty.columns


def test_reconcile_statuses():
    h = pd.DataFrame({'symbol': ['A', 'B', 'C', 'D'], 'qty': [10.0, 5.0, 3.0, 2.0]})
    ib = pd.DataFrame({'symbol': ['A', 'B', 'C', 'E'], 'qty': [10.0, 8.0, 1.0, 4.0]})
    r = pf.reconcile(h, ib).set_index('symbol')
    assert r.loc['A', 'status'] == 'match'
    assert r.loc['B', 'status'] == 'more in IB' and r.loc['B', 'difference'] == 3
    assert r.loc['C', 'status'] == 'fewer in IB'
    assert r.loc['D', 'status'] == 'not in IB' and r.loc['E', 'status'] == 'not in trades'


# ------------------------------------------------------- Portfolio class
class _Cur:
    def __init__(self, db):
        self.db, self.rows = db, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        s = ' '.join(sql.split())
        self.db['calls'].append(s[:30])
        if 'FROM trade t' in s:
            cutoff = params[0]
            # Rows without a commission column get None (unknown fee).
            self.rows = [tuple(r) + (None,) * (7 - len(r)) for r in self.db['trades']
                         if r[5] <= cutoff]
        elif 'FROM price_bars' in s:
            self.rows = [r for r in self.db['closes'] if r[0] in params[0]]
        elif 'FROM dividends' in s:
            self.rows = [r for r in self.db['divs'] if r[0] in params[0] and r[1] <= params[1]]
        elif 'FROM opening_lot' in s:
            self.rows = [r for r in self.db.get('opening', []) if r[3] <= params[0]]
        elif 'FROM cash_transaction' in s:
            self.rows = [r for r in self.db.get('cash', []) if r[3] <= params[0]]
        else:
            raise AssertionError(s)

    def fetchall(self):
        return list(self.rows)


class _Conn:
    def __init__(self, db):
        self.db = db

    def cursor(self):
        return _Cur(self.db)


def _utc(y, m, d, h=15):
    return datetime(y, m, d, h, tzinfo=timezone.utc)


@pytest.fixture
def book():
    return {
        'calls': [],
        'trades': [
            (1, 'KKK', 'SELL', 7, 70.0, _utc(2026, 3, 20)),                     # orphan
            (2, 'PFE', 'BUY', 100, 25.0, _utc(2026, 4, 1)),
            (3, 'PFE', 'SELL', 40, 27.0, _utc(2026, 6, 1)),
            (4, 'OOO', 'BUY', 30, 40.0, _utc(2026, 8, 1)),
        ],
        'closes': [('PFE', 29.26, _utc(2026, 12, 11, 20))],
        'divs': [('PFE', date(2026, 5, 8), 0.43), ('PFE', date(2026, 8, 1), 0.43)],
    }


def test_portfolio_end_to_end(book):
    p = pf.Portfolio(_Conn(book), as_of='2026-12-14')
    s = p.summary()
    assert s['trades'] == 4 and s['holdings'] == 2
    assert s['realized'] == pytest.approx(80.0)
    # dividends: 100 shares at ex 05-08 (40 of them in the closed slice), 60 at 08-01
    assert s['dividends'] == pytest.approx(100 * 0.43 + 60 * 0.43)
    assert s['unmatched_sells'] == 1 and s['unmatched_shares'] == 7
    assert s['unpriced'] == ['OOO']
    assert s['unrealized'] == pytest.approx(60 * (29.26 - 25.0))
    h = p.get_holdings().set_index('symbol')
    assert h.loc['PFE', 'last_bar_ts'] == _utc(2026, 12, 11, 20)
    n = len(book['calls'])
    p.get_holdings(), p.get_lots()                      # cached: no new queries
    assert len(book['calls']) == n


def test_portfolio_as_of_replays_the_past(book):
    p = pf.Portfolio(_Conn(book), as_of='2026-05-01')
    s = p.summary()
    assert s['trades'] == 2 and s['realized'] == 0.0 and s['dividends'] == 0.0
    assert p.get_holdings()['qty'].tolist() == [100.0]
