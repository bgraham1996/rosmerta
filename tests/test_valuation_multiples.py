"""Valuation multiples history (``market_comparison``, third part).

DB-free: hand-built fundamentals with known TTM answers, and a synthetic
``ComparisonData`` for the daily panels and the per-stock snapshot.
"""
import numpy as np
import pandas as pd
import pytest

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


def _frame(rows):
    return pd.DataFrame(rows, columns=COLS)


def _calendar_company(sym, years=(2021, 2022, 2023), q_ni=10.0, q_rev=100.0,
                      shares=100.0, extra_q=('2024-03-31',)):
    """Calendar-year filer: Q1-Q4 + FY each year; cash flow only in Q1 and FY."""
    rows = []
    for y in years:
        for i, md in enumerate(['03-31', '06-30', '09-30', '12-31'], 1):
            rows.append(_row(sym, f'{y}-{md}', f'Q{i}', revenue=q_rev, net_income=q_ni,
                             free_cash_flow=5.0 if i == 1 else np.nan,
                             total_equity=500.0, total_debt=100.0,
                             cash_and_equivalents=50.0, shares_outstanding=shares))
        rows.append(_row(sym, f'{y}-12-31', 'FY', revenue=4 * q_rev, net_income=4 * q_ni,
                         free_cash_flow=24.0, total_equity=500.0, total_debt=100.0,
                         cash_and_equivalents=50.0, shares_outstanding=shares))
    for end in extra_q:
        rows.append(_row(sym, end, 'Q1', revenue=q_rev, net_income=q_ni, free_cash_flow=7.0,
                         total_equity=500.0, total_debt=100.0, cash_and_equivalents=50.0,
                         shares_outstanding=shares))
    return rows


# --------------------------------------------------------------- known_from
def test_known_from_lags_and_fy_derived_q4():
    f = _frame([_row('A', '2024-03-31', 'Q1'), _row('A', '2024-12-31', 'FY'),
                _row('A', '2024-12-31', 'Q4'), _row('B', '2024-12-31', 'Q4')])
    kf = mc.known_from(f).dt.strftime('%Y-%m-%d').tolist()
    assert kf == ['2024-05-15', '2025-03-16', '2025-03-16', '2025-02-14']


# --------------------------------------------------------------- share counts
def _shares(sym, pairs):
    return _frame([_row(sym, end, 'Q1', shares_outstanding=s) for end, s in pairs])


def test_clean_shares_fixes_an_unrestated_pre_split_row():
    # GOOGL-like: 2021 rows already post-split, Q1-2022 row still pre-split (÷20)
    f = _shares('G', [('2021-12-31', 13.242e9), ('2022-03-31', 0.6588e9),
                      ('2022-06-30', 13.078e9)])
    out = mc.clean_shares(f)['shares_outstanding'].tolist()
    assert out == pytest.approx([13.242e9, 0.6588e9 * 20, 13.078e9])


def test_clean_shares_rescales_history_before_successive_splits():
    # NVDA-like: 4:1 then 10:1, older rows never restated
    f = _shares('N', [('2020-01-31', 0.612e9), ('2021-01-31', 2.479e9),
                      ('2024-01-28', 2.46e9), ('2024-07-28', 24.6e9)])
    out = mc.clean_shares(f)['shares_outstanding'].tolist()
    assert out == pytest.approx([0.612e9 * 40, 2.479e9 * 10, 2.46e9 * 10, 24.6e9])


def test_clean_shares_drops_placeholders_and_outliers(monkeypatch):
    monkeypatch.setattr(mc, 'MIN_SHARES', 1e6)          # the real floor
    f = _shares('V', [('2019-12-31', 100), ('2020-03-31', 517e6), ('2020-06-30', 520e6),
                      ('2020-09-30', 523e6), ('2020-12-31', 3.7e9)])
    out = mc.clean_shares(f)['shares_outstanding']
    assert np.isnan(out.iloc[0])                         # placeholder 100
    assert np.isnan(out.iloc[4])                         # ×7, not a split ratio -> outlier
    assert out.iloc[1:4].tolist() == pytest.approx([517e6, 520e6, 523e6])


# ----------------------------------------------------------------- TTM flows
def _q(ends, vals):
    return pd.Series(vals, index=pd.to_datetime(ends), dtype=float)


def test_ttm_sums_four_consecutive_quarters():
    q = _q(['2024-03-31', '2024-06-30', '2024-09-30', '2024-12-31'], [1, 2, 3, 4])
    assert mc._ttm_flow(q, _q([], []), [pd.Timestamp('2024-12-31')]) == [(10.0, 'quarters')]


def test_ttm_rejects_non_consecutive_quarters():
    q = _q(['2023-09-30', '2024-03-31', '2024-06-30', '2024-09-30'], [1, 2, 3, 4])
    assert np.isnan(mc._ttm_flow(q, _q([], []), [pd.Timestamp('2024-09-30')])[0][0])


def test_ttm_uses_annual_at_fiscal_year_end():
    q = _q(['2024-12-31'], [np.nan])
    a = _q(['2024-12-31'], [40])
    assert mc._ttm_flow(q, a, [pd.Timestamp('2024-12-31')]) == [(40.0, 'annual')]


def test_ttm_bridges_annual_plus_ytd():
    # PFE-like: FY25 9.075, Q1-26 2.179, Q1-25 1.771 -> 9.483
    q = _q(['2025-03-30', '2025-06-29', '2026-03-29'], [1.771, np.nan, 2.179])
    a = _q(['2025-12-31'], [9.075])
    (val, basis), = mc._ttm_flow(q, a, [pd.Timestamp('2026-03-29')])
    assert basis == 'annual+ytd' and val == pytest.approx(9.483)


def test_ttm_bridge_needs_every_quarter_since_and_a_year_ago():
    a = _q(['2025-12-31'], [9.0])
    q = _q(['2025-03-30', '2026-03-29', '2026-06-28'], [1.0, 2.0, np.nan])
    assert np.isnan(mc._ttm_flow(q, a, [pd.Timestamp('2026-06-28')])[0][0])
    q2 = _q(['2026-03-29'], [2.0])                      # no prior-year quarter
    assert np.isnan(mc._ttm_flow(q2, a, [pd.Timestamp('2026-03-29')])[0][0])


def test_ttm_table_fcf_fallback_and_ignores_quarter_labels():
    rows = [
        # KO-style mislabelled quarters: labels say Q2..Q4, ends are Mar/Jun/Sep
        _row('K', '2026-04-03', 'Q2', revenue=1.0),
        _row('K', '2026-07-03', 'Q3', revenue=2.0),
        _row('K', '2026-10-02', 'Q4', revenue=3.0),
        _row('K', '2025-12-31', 'Q4', revenue=4.0, operating_cash_flow=10.0, capex=3.0),
    ]
    t = mc.ttm_table(_frame(rows)).set_index('period_end')
    assert t.loc['2026-10-02', 'revenue'] == 10.0
    assert t.loc['2026-10-02', 'revenue_basis'] == 'quarters'
    assert t.loc['2025-12-31', 'free_cash_flow'] != t.loc['2025-12-31', 'free_cash_flow']  # NaN: one quarter only
    t2 = mc.ttm_table(_frame([_row('K', '2025-12-31', 'FY', operating_cash_flow=10.0,
                                   capex=3.0)]))
    assert t2.loc[0, 'free_cash_flow'] == 7.0


# ---------------------------------------------------------------- as-of panel
def test_asof_panel_newest_period_wins_and_max_age():
    t = pd.DataFrame({
        'symbol': ['A', 'A', 'A'],
        'period_end': pd.to_datetime(['2024-03-31', '2024-06-30', '2023-12-31']),
        'known_from': pd.to_datetime(['2024-05-15', '2024-08-14', '2024-06-01']),
        'x': [1.0, 2.0, 9.0],
    })
    dates = pd.DatetimeIndex(pd.to_datetime(['2024-05-01', '2024-06-10', '2024-09-01',
                                             '2025-12-01']))
    v, e = mc.asof_panel(t, 'x', dates, ['A'], max_age_days=450)
    assert np.isnan(v.iloc[0, 0])
    assert v['A'].tolist()[1:3] == [1.0, 2.0]            # late FY (9.0) never wins
    assert np.isnan(v.iloc[3, 0]) and pd.isna(e.iloc[3, 0])   # 2024-06-30 is > 450 days old


# -------------------------------------------------------------- full panels
def _data(n_stocks=6, extra_rows=()):
    dates = pd.bdate_range('2022-01-03', '2024-06-28')
    closes, fund = [], []
    for k in range(1, n_stocks + 1):
        sym = f'P{k}'
        closes += [(sym, d, 10.0 * k) for d in dates]
        fund += _calendar_company(sym)
    fund += list(extra_rows)
    tags = pd.DataFrame([(f'P{k}', 'industry', 'x') for k in range(1, n_stocks + 1)],
                        columns=['symbol', 'category', 'tag'])
    return mc.ComparisonData(
        list_name='core', members=pd.DataFrame({'symbol': [f'P{k}' for k in range(1, n_stocks + 1)]}),
        closes=pd.DataFrame(closes, columns=['symbol', 'date', 'close']),
        benchmark_closes=pd.DataFrame(columns=['symbol', 'date', 'close']),
        tags=tags, fundamentals=_frame(fund))


def test_multiples_panels_values_and_no_lookahead():
    p = mc.multiples_panels(_data())
    d = pd.Timestamp('2023-06-30')
    # P2: price 20, shares 100 -> mcap 2000; TTM NI 40, rev 400, equity 500
    assert p['market_cap'].at[d, 'P2'] == 2000.0
    assert p['pe'].at[d, 'P2'] == pytest.approx(50.0)
    assert p['ps'].at[d, 'P2'] == pytest.approx(5.0)
    assert p['pb'].at[d, 'P2'] == pytest.approx(4.0)
    assert p['ev_sales'].at[d, 'P2'] == pytest.approx((2000 + 100 - 50) / 400)
    assert p['earnings_yield'].at[d, 'P2'] == pytest.approx(0.02)
    # Q1-2023 FCF via annual+ytd: 24 + 5 - 5 = 24
    assert p['pfcf'].at[d, 'P2'] == pytest.approx(2000 / 24)
    assert p['fcf_basis'].at[d, 'P2'] == 'annual+ytd'
    # Nothing is known before the first filing lag passes (first Q1 2021 -> 2021-05-15,
    # but four consecutive quarters only exist from 2021-12-31 -> known 2022-03-16)
    assert np.isnan(p['pe'].at[pd.Timestamp('2022-03-15'), 'P2'])
    assert p['pe'].at[pd.Timestamp('2022-03-16'), 'P2'] == pytest.approx(50.0)


def test_losses_and_missing_debt():
    extra = [_row('P1', '2024-03-31', 'Q1', revenue=100.0, net_income=-200.0,
                  free_cash_flow=7.0, total_equity=500.0, total_debt=np.nan,
                  cash_and_equivalents=50.0, shares_outstanding=100.0)]
    data = _data(extra_rows=extra)
    p = mc.multiples_panels(data)
    d = pd.Timestamp('2024-06-28')        # Q1-24 known from 2024-05-15
    assert np.isnan(p['pe'].at[d, 'P1'])                  # TTM NI 30 - 200 < 0
    assert p['earnings_yield'].at[d, 'P1'] < 0
    # debt missing in the newest quarter -> the latest known debt (100) is used
    assert p['ev_sales'].at[d, 'P1'] == pytest.approx((1000 + 100 - 50) / 400)
    # never any debt figure -> EV is NaN, not computed with zero debt
    data2 = _data()
    data2.fundamentals.loc[data2.fundamentals['symbol'] == 'P1', 'total_debt'] = np.nan
    assert mc.multiples_panels(data2)['ev_sales']['P1'].isna().all()


def test_multiples_snapshot_vs_peers_and_history():
    s = mc.multiples_snapshot(_data(), as_of='2024-06-28').set_index('symbol')
    assert list(s.reset_index().columns) == mc.MULTIPLE_COLUMNS
    # P1 pe 25; peers P2..P6 pe 50..150 -> median 100
    assert s.loc['P1', 'pe'] == pytest.approx(25.0)
    assert s.loc['P1', 'pe_peer_median'] == pytest.approx(100.0)
    assert s.loc['P1', 'pe_vs_peers'] == pytest.approx(-0.75)
    assert s.loc['P1', 'pe_vs_history'] == pytest.approx(0.0)
    assert s.loc['P1', 'pe_5y_percentile'] == pytest.approx(1.0)
    assert (s.loc['P1', 'peer_level'], s.loc['P1', 'peer_group']) == ('industry', 'x')
    assert s.loc['P1', 'fundamentals_end'] == pd.Timestamp('2024-03-31')
    assert s.loc['P1', 'fundamentals_age_days'] == (pd.Timestamp('2024-06-28')
                                                    - pd.Timestamp('2024-03-31')).days


def test_peer_median_needs_enough_values():
    # 3 stocks: each has 2 peers < MIN_PEER_VALUES, and the group (3) falls back to
    # the universe, which is the same 2 peers
    s = mc.multiples_snapshot(_data(n_stocks=3), as_of='2024-06-28').set_index('symbol')
    assert s['pe_peer_median'].isna().all()
    assert s.loc['P1', 'peer_level'] == 'universe'


def test_multiple_history_and_bad_input():
    data = _data()
    h = mc.multiple_history(data, 'P1', 'pe')
    assert list(h.columns) == ['stock', 'peer_median']
    assert h['peer_median'].dropna().iloc[-1] == pytest.approx(100.0)
    with pytest.raises(ValueError):
        mc.multiple_history(data, 'P1', 'peg')
    with pytest.raises(KeyError):
        mc.multiple_history(data, 'ZZ', 'pe')
