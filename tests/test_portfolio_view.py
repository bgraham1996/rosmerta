"""Portfolio view: data shaping, figures and layout (DB-free)."""
import json
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from dashboards.figures import portfolio as figs
from dashboards.views import portfolio as pv
from data_models.portfolio import Portfolio


def _utc(y, m, d, h=15):
    return datetime(y, m, d, h, tzinfo=timezone.utc)


class _Cur:
    def __init__(self, db):
        self.db, self.rows = db, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        s = ' '.join(sql.split())
        if 'FROM trade t' in s:
            self.rows = [tuple(r) + (None,) * (7 - len(r)) for r in self.db['trades']
                         if r[5] <= params[0]]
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


@pytest.fixture
def portfolio():
    db = {
        'trades': [
            (1, 'KKK', 'SELL', 7, 70.0, _utc(2026, 3, 20)),
            (2, 'PFE', 'BUY', 100, 25.0, _utc(2026, 4, 1)),
            (3, 'PFE', 'SELL', 40, 27.0, _utc(2026, 6, 1)),
            (4, 'BMY', 'BUY', 10, 50.0, _utc(2026, 4, 2)),
            (5, 'BMY', 'SELL', 10, 48.0, _utc(2026, 7, 2)),
            (6, 'OOO', 'BUY', 30, 40.0, _utc(2026, 8, 1)),
        ],
        'closes': [('PFE', 29.26, _utc(2026, 12, 11, 20)), ('OOO', 20.0, _utc(2026, 12, 11, 20))],
        'divs': [('PFE', date(2026, 5, 8), 0.43), ('PFE', date(2026, 8, 1), 0.43)],
    }
    return Portfolio(_Conn(db), as_of='2026-12-14')


def test_book_view_data(portfolio):
    v = pv.book_view_data(portfolio)
    labels = dict(v['headline'])
    assert labels['Realised (gross)'] == '+60.00'                   # PFE +80, BMY −20
    assert labels['Holdings / trades'] == '2 / 6'
    assert len(v['warnings']) == 2 and 'KKK 7 (2026-03-20)' in v['warnings'][0]
    assert 'no stored commission' in v['warnings'][1]        # fixture trades carry no fees
    assert labels['Fees (closed)'] == '0.00' and labels['Realised (net)'] == '+60.00'
    assert labels['Dividends received (net)'] == '0.00'      # no cash_transaction rows
    assert [r['symbol'] for r in v['holdings_rows']] == ['OOO', 'PFE']
    assert v['holdings_rows'][1]['last_bar_ts'] == '2026-12-11 20:00'
    assert v['closed_rows'][0]['close_dt'] == '2026-07-02'           # newest exit first
    stats = dict(v['stat_items'])
    assert stats['Win rate'].startswith('50%') and stats['Closed slices'].startswith('2')
    assert v['symbols'] == ['BMY', 'KKK', 'OOO', 'PFE']
    assert v['default_symbol'] == 'PFE'                               # largest market value
    json.dumps(v['holdings_rows'] + v['closed_rows'] + v['dividend_rows'])
    assert {r['ex_date'] for r in v['dividend_rows']} == {'2026-05-08', '2026-08-01'}
    for cols, rows in ((pv.holdings_column_defs(), v['holdings_rows']),
                       (pv.closed_column_defs(), v['closed_rows']),
                       (pv.dividend_column_defs(), v['dividend_rows'])):
        assert {c['field'] for c in cols} <= set(rows[0])


def test_unpriced_warning_and_chart_helpers(portfolio):
    portfolio.get_holdings()
    portfolio._holdings.loc[portfolio._holdings['symbol'] == 'OOO', 'price_missing'] = True
    portfolio._holdings.loc[portfolio._holdings['symbol'] == 'OOO',
                            ['last_close', 'market_value', 'unrealized']] = float('nan')
    v = pv.book_view_data(portfolio)
    assert any('No stored prices for OOO' in w for w in v['warnings'])
    t = pv.symbol_trades(v['trades'], 'PFE')
    assert t['side'].tolist() == ['BUY', 'SELL'] and t['dt'].dt.tz is None
    assert pv.avg_cost_for(v['holdings'], 'PFE') == pytest.approx(25.0)
    assert pv.avg_cost_for(v['holdings'], 'BMY') is None


def test_book_before_any_sell(portfolio):
    p = Portfolio(portfolio.conn, as_of='2026-04-15')      # two buys, one orphan sell
    v = pv.book_view_data(p)
    assert v['closed_rows'] == [] and v['stat_items'] == [] and v['by_month'].empty
    assert dict(v['headline'])['Realised (gross)'] == '+0.00'
    assert not figs.realized_by_month_figure(v['by_month']).data


def test_figures(portfolio):
    v = pv.book_view_data(portfolio)
    assert len(figs.realized_by_month_figure(v['by_month']).data) == 2   # realised + dividends
    assert len(figs.holding_period_figure(v['closed']).data) == 1
    closes = pd.DataFrame({'date': pd.date_range('2026-03-01', '2026-12-11', freq='B'),
                           'close': 27.0})
    fig = figs.trades_chart_figure(closes, pv.symbol_trades(v['trades'], 'PFE'), 'PFE', 25.0)
    assert [t.name for t in fig.data] == ['PFE', 'Buy', 'Sell']
    assert not figs.trades_chart_figure(closes.iloc[0:0], v['trades'], 'X').data
    assert not figs.realized_by_month_figure(v['by_month'].iloc[0:0]).data
    assert not figs.holding_period_figure(v['closed'].iloc[0:0]).data


def test_layout_and_registration():
    from dashboards.registry import get_registered_views
    assert get_registered_views()['portfolio'] is pv.PortfolioView
    ids = set()

    def walk(node):
        cid = getattr(node, 'id', None)
        if cid:
            ids.add(cid)
        children = getattr(node, 'children', None)
        for child in children if isinstance(children, list) else [children]:
            if child is not None and not isinstance(child, str):
                walk(child)
    walk(pv.PortfolioView().layout())
    assert {'portfolio--as-of', 'portfolio--holdings-grid', 'portfolio--closed-grid',
            'portfolio--by-month-chart', 'portfolio--trades-chart', 'portfolio--symbol'} <= ids
    from dashboards.app import create_app
    assert any('portfolio--trades-chart' in k for k in create_app().callback_map)
