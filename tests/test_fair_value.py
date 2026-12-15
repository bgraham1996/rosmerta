"""Fair-value price model (``fair_value``).

DB-free: hand-built panels for the band maths, a synthetic ``ComparisonData``
with known multiples for the snapshot, and an injected upside panel for the
backtest mechanics.
"""
import numpy as np
import pandas as pd
import pytest

from price_models import fair_value as fv
from price_models import market_comparison as mc
COLS = mc.FUNDAMENTAL_COLUMNS

#: fixtures below use 100 shares per company for readable maths
pytestmark = pytest.mark.usefixtures('unit_scale_shares')


def _row(sym, end, ptype, **vals):
    base = {c: np.nan for c in COLS}
    base.update(symbol=sym, period_end=pd.Timestamp(end), period_type=ptype,
                fiscal_year=pd.Timestamp(end).year)
    base.update(vals)
    return base


def _company(sym):
    """Calendar filer, constant results: quarterly NI 10, revenue 100; cash flow
    only in Q1 (5) and FY (24); 100 shares."""
    rows = []
    bal = dict(total_equity=500.0, total_debt=100.0, cash_and_equivalents=50.0,
               shares_outstanding=100.0)
    for y in (2021, 2022, 2023):
        for i, md in enumerate(['03-31', '06-30', '09-30', '12-31'], 1):
            rows.append(_row(sym, f'{y}-{md}', f'Q{i}', revenue=100.0, net_income=10.0,
                             free_cash_flow=5.0 if i == 1 else np.nan, **bal))
        rows.append(_row(sym, f'{y}-12-31', 'FY', revenue=400.0, net_income=40.0,
                         free_cash_flow=24.0, **bal))
    rows.append(_row(sym, '2024-03-31', 'Q1', revenue=100.0, net_income=10.0,
                     free_cash_flow=5.0, **bal))
    return rows


def _data(n=6):
    dates = pd.bdate_range('2022-01-03', '2024-06-28')
    syms = [f'P{k}' for k in range(1, n + 1)]
    closes = [(s, d, 10.0 * k) for k, s in enumerate(syms, 1) for d in dates]
    fund = [r for s in syms for r in _company(s)]
    return mc.ComparisonData(
        list_name='core', members=pd.DataFrame({'symbol': syms}),
        closes=pd.DataFrame(closes, columns=['symbol', 'date', 'close']),
        benchmark_closes=pd.DataFrame(columns=['symbol', 'date', 'close']),
        tags=pd.DataFrame([(s, 'industry', 'x') for s in syms],
                          columns=['symbol', 'category', 'tag']),
        fundamentals=pd.DataFrame(fund, columns=COLS))


# ------------------------------------------------------------ references
def test_peer_median_panel_leaves_stock_out_and_needs_values():
    idx = pd.bdate_range('2024-01-01', periods=2)
    panel = pd.DataFrame({'A': [1.0, 1.0], 'B': [2.0, np.nan], 'C': [3.0, 3.0],
                          'D': [4.0, 4.0]}, index=idx)
    groups = mc.resolve_peer_groups(pd.DataFrame(columns=['symbol', 'category', 'tag']),
                                    list(panel.columns))
    pm = fv.peer_median_panel(panel, groups)
    assert pm.at[idx[0], 'A'] == pytest.approx(3.0)       # median of B, C, D
    assert np.isnan(pm.at[idx[1], 'A'])                   # only C, D -> < 3 values
    assert pm.at[idx[1], 'B'] == pytest.approx(3.0)       # A, C, D


def test_history_median_uses_only_the_past():
    idx = pd.bdate_range('2020-01-01', periods=400)
    s = pd.Series(10.0, index=idx)
    s.iloc[300:] = 50.0
    h = fv.history_median_panel(s.to_frame('A'))['A']
    assert np.isnan(h.iloc[248]) and h.iloc[249] == 10.0  # min 250 values
    assert h.iloc[299] == 10.0                            # unaffected by the later jump


# ------------------------------------------------------------------ band
def test_band_from_methods_quantiles_and_validity():
    idx, cols = pd.bdate_range('2024-01-01', periods=1), ['A', 'B']
    m = lambda a, b: pd.DataFrame([[a, b]], index=idx, columns=cols)  # noqa: E731
    band = fv.band_from_methods({'m1': m(10, 5), 'm2': m(20, -1), 'm3': m(30, np.inf),
                                 'm4': m(40, np.nan)})
    assert (band['low'].at[idx[0], 'A'], band['mid'].at[idx[0], 'A'],
            band['high'].at[idx[0], 'A']) == pytest.approx((17.5, 25.0, 32.5))
    assert band['n_methods'].at[idx[0], 'B'] == 1         # -1, inf, NaN rejected
    assert np.isnan(band['mid'].at[idx[0], 'B'])          # 1 < MIN_METHODS


def test_band_needs_two_different_multiples():
    idx, cols = pd.bdate_range('2024-01-01', periods=1), ['A']
    m = lambda a: pd.DataFrame([[a]], index=idx, columns=cols)  # noqa: E731
    only_ps = fv.band_from_methods({'ps_peers': m(10), 'ps_history': m(20),
                                    'pe_peers': m(np.nan)})
    assert only_ps['n_methods'].iat[0, 0] == 2 and np.isnan(only_ps['mid'].iat[0, 0])
    two = fv.band_from_methods({'ps_peers': m(10), 'pe_history': m(20)})
    assert two['mid'].iat[0, 0] == pytest.approx(15.0)


def test_no_peer_methods_when_peers_are_the_whole_universe():
    # 3 stocks: the industry group is too small, so peers fall back to the universe
    s = fv.fair_value_snapshot(_data(n=3), as_of='2024-06-28').set_index('symbol')
    assert s[[f'fv_{m}_peers' for m in fv.FV_MULTIPLES]].isna().all(axis=None)
    assert s.loc['P1', 'methods'] == 'pe_history, ps_history, pfcf_history'
    assert s.loc['P1', 'fv_mid'] == pytest.approx(10.0)


def test_band_position():
    assert fv.band_position(5, 10, 20) == fv.BELOW
    assert fv.band_position(10, 10, 20) == fv.INSIDE
    assert fv.band_position(25, 10, 20) == fv.ABOVE
    assert fv.band_position(5, np.nan, 20) is None


# -------------------------------------------------------------- snapshot
def test_fair_value_snapshot_known_answer():
    s = fv.fair_value_snapshot(_data(), as_of='2024-06-28').set_index('symbol')
    assert list(s.reset_index().columns) == fv.FAIR_VALUE_COLUMNS
    p1 = s.loc['P1']
    # P1 price 10: P/E 25 vs peer median 100 -> 40; P/S and P/FCF likewise 40.
    for m in ('pe', 'ps', 'pfcf'):
        assert p1[f'fv_{m}_peers'] == pytest.approx(40.0)
        assert p1[f'fv_{m}_history'] == pytest.approx(10.0)   # constant history
    # methods 40,40,40,10,10,10 -> IQR 10..40, median 25
    assert (p1['fv_low'], p1['fv_mid'], p1['fv_high']) == pytest.approx((10.0, 25.0, 40.0))
    assert p1['upside'] == pytest.approx(1.5)
    assert p1['band_position'] == fv.INSIDE
    assert p1['n_methods'] == 6 and p1['methods'].count('_') == 6
    # the dearest stock (P6, P/E 150 vs peer median 75): peers-implied price below 60
    assert s.loc['P6', 'fv_pe_peers'] == pytest.approx(60.0 * 75 / 150)


def test_fair_value_history_and_unknown_symbol():
    data = _data()
    h = fv.fair_value_history(data, 'P1')
    assert {'price', 'low', 'mid', 'high', 'upside', 'pe_peers'} <= set(h.columns)
    assert h['mid'].dropna().iloc[-1] == pytest.approx(25.0)
    with pytest.raises(KeyError):
        fv.fair_value_history(data, 'ZZ')


# -------------------------------------------------------------- backtest
def test_forward_returns_bar_count():
    p = pd.DataFrame({'A': [10.0, 11.0, 12.1]}, index=pd.bdate_range('2024-01-01', periods=3))
    f = fv.forward_returns(p, 1)['A']
    assert f.iloc[:2].tolist() == pytest.approx([0.1, 0.1]) and np.isnan(f.iloc[2])


def _injected(n_stocks=6, days=300):
    """Upside = k for stock k; stock k's price grows faster the larger k is."""
    idx = pd.bdate_range('2023-01-02', periods=days)
    t = np.arange(days)
    prices = pd.DataFrame({f'S{k}': 10 * np.exp(0.0005 * k * t) for k in range(1, n_stocks + 1)},
                          index=idx)
    upside = pd.DataFrame({c: float(k) for k, c in enumerate(prices.columns, 1)}, index=idx)
    data = mc.ComparisonData('core', pd.DataFrame(), pd.DataFrame(), pd.DataFrame(),
                             pd.DataFrame(), pd.DataFrame())
    data._cache.update(prices=prices, fair_value={'upside': upside})
    return data


def test_backtest_ranks_cheap_stocks_that_then_outperform():
    res = fv.fair_value_backtest(_injected(), horizon_bars=21, buckets=3, min_stocks=6)
    s = res['summary']
    assert s['dates'] > 5
    assert s['mean_ic'] == pytest.approx(1.0)
    assert s['ic_positive_share'] == 1.0 and s['mean_spread'] > 0
    b = res['by_bucket'].set_index('bucket')
    assert b['mean_excess'].is_monotonic_increasing
    assert b.loc[3, 'hit_rate'] == 1.0 and b.loc[1, 'hit_rate'] == 0.0
    # the last month-ends have no 21-bar forward return and are skipped
    assert res['by_date']['date'].max() <= _injected()._cache['prices'].index[-22]


def test_backtest_with_too_few_stocks_is_empty():
    res = fv.fair_value_backtest(_injected(n_stocks=4), min_stocks=20)
    assert res['summary'] == {'dates': 0} and res['by_bucket'].empty
