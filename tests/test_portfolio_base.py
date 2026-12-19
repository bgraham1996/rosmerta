"""Portfolio in a base currency (design cross-currency.md D1–D5). DB-free; synthetic
USD trades and a GBPUSD series with known rates. All figures are made up."""
from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import pytest

from data_models import fx
from data_models import portfolio as pf

UTC = timezone.utc


def _gbpusd():
    """GBPUSD hourly: 1.25 in January, 1.40 from March (the dollar falls), 1.10 from June."""
    idx = pd.to_datetime(['2025-01-02 15:00', '2025-03-03 15:00', '2025-06-02 15:00',
                          '2025-06-09 15:00'], utc=True)
    hourly = pd.DataFrame({'GBPUSD': [1.25, 1.40, 1.10, 1.10]}, index=idx)
    return hourly


def _usd_to_gbp():
    return fx.rate_series(_gbpusd(), None, 'USD', 'GBP')


# ------------------------------------------------------------------ rate helpers
def test_base_currency_setting(monkeypatch):
    monkeypatch.delenv('ROSMERTA_BASE_CURRENCY', raising=False)
    assert fx.base_currency() == 'USD'
    monkeypatch.setenv('ROSMERTA_BASE_CURRENCY', 'gbp')
    assert fx.base_currency() == 'GBP'


def test_rate_series_prefers_hourly_and_stamps_daily_at_close():
    daily = pd.DataFrame({'GBPUSD': [1.20, 1.30]},
                         index=pd.to_datetime(['2024-12-31', '2025-01-02'], utc=True))
    s = fx.rate_series(_gbpusd(), daily, 'USD', 'GBP')
    assert s.index[0] == pd.Timestamp('2024-12-31 22:00', tz='UTC')       # daily close time
    assert s.loc['2025-01-02 15:00'] == pytest.approx(1 / 1.25)            # hourly wins that day
    assert s.loc['2025-01-02 22:00'] == pytest.approx(1 / 1.30)


def test_rate_at_in_force_and_staleness():
    s = _usd_to_gbp()
    got = fx.rate_at(s, ['2024-12-01', '2025-01-02 16:00', '2025-03-05', '2025-08-01'])
    assert np.isnan(got[0])                                                # before the first rate
    assert got[1] == pytest.approx(0.8) and got[2] == pytest.approx(1 / 1.40)
    assert np.isnan(got[3])                                                # > 7 days stale


# ------------------------------------------------------------------ pure layer
def _book():
    t = lambda s: pd.Timestamp(s, tz='UTC')  # noqa: E731
    trades = pd.DataFrame([
        (1, 'AAA', 'BUY', 10, 100.0, t('2025-01-02 16:00'), 2.0),
        (2, 'AAA', 'SELL', 4, 110.0, t('2025-03-03 16:00'), 1.0),
        (3, 'BBB', 'BUY', 5, 50.0, t('2025-03-03 16:00'), 1.0),
    ], columns=pf.TRADE_COLUMNS + ['commission'])
    return pf.fifo_match(trades)


def test_closed_slice_split_adds_up():
    _, closed, _ = _book()
    c = pf.closed_in_base(closed, {'AAA': _usd_to_gbp()}).iloc[0]
    # bought 4 @ $100 at 0.80 £/$; sold 4 @ $110 at 1/1.40 £/$
    assert c['cost_base'] == pytest.approx(4 * 100 * 0.8)
    assert c['proceeds_base'] == pytest.approx(4 * 110 / 1.40)
    assert c['price_effect'] + c['fx_effect'] == pytest.approx(c['realized_base'])
    assert c['realized'] > 0 and c['realized_base'] < 0     # a $ gain, a £ loss: the dollar fell
    assert c['fees_base'] == pytest.approx(0.8 * 4 * 0.2 + 1.0 / 1.40)   # buy fees then sell fee
    assert c['realized_net_base'] == pytest.approx(c['realized_base'] - c['fees_base'])


def test_holdings_in_base_and_split():
    open_lots, _, _ = _book()
    rate_of = {'AAA': _usd_to_gbp(), 'BBB': _usd_to_gbp()}
    lots = pf.lots_in_base(open_lots, rate_of)
    px = pd.DataFrame({'symbol': ['AAA', 'BBB'], 'close': [120.0, 40.0],
                       'ts': pd.to_datetime(['2025-06-02 20:00'] * 2, utc=True)})
    h = pf.holdings_in_base(pf.holdings(open_lots, px), lots, rate_of, {'AAA': 'USD', 'BBB': 'USD'},
                            'GBP').set_index('symbol')
    a = h.loc['AAA']
    assert a['rate_now'] == pytest.approx(1 / 1.10)
    assert a['cost_basis_base'] == pytest.approx(6 * 100 * 0.8)
    assert a['market_value_base'] == pytest.approx(6 * 120 / 1.10)
    assert a['price_effect'] + a['fx_effect'] == pytest.approx(a['unrealized_base'])
    assert a['fx_effect'] > 0                                # the dollar rose since January
    assert not a['rate_missing'] and a['currency'] == 'USD'


def test_stock_in_base_currency_needs_no_rate():
    open_lots, _, _ = _book()
    lots = pf.lots_in_base(open_lots, {'AAA': None, 'BBB': None})
    assert (lots['rate_open'] == 1.0).all()


def test_missing_rate_is_nan_not_one():
    open_lots, closed, _ = _book()
    early = fx.rate_series(pd.DataFrame({'GBPUSD': [1.3]},
                                        index=pd.to_datetime(['2025-03-03 15:00'], utc=True)),
                           None, 'USD', 'GBP')
    c = pf.closed_in_base(closed, {'AAA': early})
    assert np.isnan(c['rate_open'].iloc[0]) and np.isnan(c['realized_base'].iloc[0])


def test_cash_in_base():
    cash = pd.DataFrame({'symbol': ['AAA', 'AAA'], 'txn_type': ['dividend', 'withholding_tax'],
                         'amount': [10.0, -1.5], 'pay_date': [date(2025, 3, 3)] * 2,
                         'currency': ['USD', None]})
    out = pf.cash_in_base(cash, 'currency', {'USD': _usd_to_gbp()}, 'USD')   # base USD: 1.0
    assert out['amount_base'].tolist() == [10.0, -1.5]
    out = pf.cash_in_base(cash.assign(currency='USD'), 'currency', {'USD': _usd_to_gbp()}, 'GBP')
    assert out['amount_base'].iloc[0] == pytest.approx(10 / 1.40)


# ------------------------------------------------------------------ Portfolio(base=)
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
            self.rows = self.db['trades']
        elif 'FROM price_bars p JOIN stocks s USING (stock_id) WHERE s.sec_type' in s:
            bar = params[0]
            self.rows = [('GBPUSD', ts, v) for ts, v in self.db['fx'][bar]]
        elif 'FROM price_bars' in s:
            self.rows = self.db['closes']
        elif 'FROM dividends' in s:
            self.rows = []
        elif 'FROM opening_lot' in s:
            self.rows = []
        elif 'COALESCE(c.currency' in s:
            self.rows = self.db['cash_ccy']
        elif 'FROM cash_transaction' in s:
            self.rows = [r[:4] for r in self.db['cash_ccy']]
        elif 'SELECT symbol, currency FROM stocks' in s:
            self.rows = [('AAA', 'USD'), ('BBB', 'USD')]
        else:
            raise AssertionError(s)

    def fetchall(self):
        return list(self.rows)


class _Conn:
    def __init__(self, db):
        self.db = db

    def cursor(self):
        return _Cur(self.db)


def _db():
    t = lambda s: datetime.fromisoformat(s).replace(tzinfo=UTC)  # noqa: E731
    return {
        'trades': [(1, 'AAA', 'BUY', 10, 100.0, t('2025-01-02 16:00'), 2.0),
                   (2, 'AAA', 'SELL', 4, 110.0, t('2025-03-03 16:00'), 1.0),
                   (3, 'BBB', 'BUY', 5, 50.0, t('2025-03-03 16:00'), 1.0)],
        'closes': [('AAA', 120.0, t('2025-06-02 20:00')), ('BBB', 40.0, t('2025-06-02 20:00'))],
        'fx': {'1 hour': [(t('2025-01-02 15:00'), 1.25), (t('2025-03-03 15:00'), 1.40),
                          (t('2025-06-02 15:00'), 1.10)],
               '1 day': []},
        'cash_ccy': [('AAA', 'dividend', 10.0, date(2025, 3, 3), 'USD')],
    }


def test_portfolio_base_end_to_end():
    p = pf.Portfolio(_Conn(_db()), as_of='2025-06-03', base='gbp')
    s = p.base_summary()
    assert s['base'] == 'GBP' and s['currencies'] == ['USD']
    assert s['unrealized_price'] + s['unrealized_fx'] == pytest.approx(s['unrealized'])
    assert s['realized_price'] + s['realized_fx'] == pytest.approx(s['realized'])
    assert s['dividends_received'] == pytest.approx(10 / 1.40)
    assert s['rate_missing'] == [] and s['cash_rate_missing'] == 0
    native = p.summary()
    assert native['unrealized'] == pytest.approx(6 * 20 + 5 * -10)        # unchanged native view


def test_portfolio_without_base_refuses_base_views():
    p = pf.Portfolio(_Conn(_db()), as_of='2025-06-03')
    with pytest.raises(ValueError):
        p.base_summary()


# ------------------------------------------------------------------ D6 guard
def test_mixed_currency_guard(caplog):
    from price_models import market_comparison as mc
    same = pd.DataFrame({'symbol': ['A', 'B'], 'currency': ['USD', 'usd']})
    assert mc.warn_mixed_currencies(same, 'core') is None
    mixed = pd.DataFrame({'symbol': ['A', 'B', 'C', 'D'],
                          'currency': ['USD', 'USD', 'GBP', None]})
    with caplog.at_level('WARNING'):
        msg = mc.warn_mixed_currencies(mixed, 'core')
    assert 'most members are USD' in msg and 'GBP: C' in msg and '?: D' in msg
    assert 'mixes currencies' in caplog.text
    assert mc.member_currencies(pd.DataFrame()) == {}


# ------------------------------------------------------------------ dashboard
def test_dashboard_book_view_in_base():
    import json
    from dashboards.views import portfolio as pv
    p = pf.Portfolio(_Conn(_db()), as_of='2025-06-03', base='GBP')
    v = pv.book_view_data(p, in_base=True)
    labels = [k for k, _ in v['headline']]
    assert 'Unrealised (GBP)' in labels and '… price / FX' in labels
    json.dumps(v['holdings_rows'])
    json.dumps(v['closed_rows'])
    assert {'cost_basis_base', 'price_effect', 'fx_effect', 'rate_now'} <= set(v['holdings_rows'][0])
    assert {'realized_base', 'fx_effect'} <= set(v['closed_rows'][0])
    native = pv.book_view_data(pf.Portfolio(_Conn(_db()), as_of='2025-06-03'))
    assert 'Unrealised' in [k for k, _ in native['headline']]


def test_dashboard_columns_and_toggle():
    from dashboards.views import portfolio as pv
    assert 'unrealized_base' in [c['field'] for c in pv.holdings_column_defs('GBP')]
    assert 'unrealized' in [c['field'] for c in pv.holdings_column_defs()]
    assert 'realized_base' in [c['field'] for c in pv.closed_column_defs('GBP')]
    assert [o['value'] for o in pv.currency_options('GBP')] == [pv.NATIVE, 'GBP']
    assert [o['value'] for o in pv.currency_options('USD')] == [pv.NATIVE]
