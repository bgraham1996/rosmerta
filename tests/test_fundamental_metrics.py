"""Read-time fundamental metrics (``price_models/fundamental_metrics.py``, D8).

DB-free: synthetic quarterly fundamentals with constant figures, so every TTM
value and metric has a closed form.
"""
import numpy as np
import pandas as pd
import pytest

from price_models import fundamental_metrics as fm
from price_models import market_comparison as mc
from price_models import valuation_score as vs

pytestmark = pytest.mark.usefixtures('unit_scale_shares')
COLS = mc.FUNDAMENTAL_COLUMNS
QUARTER_ENDS = ['03-31', '06-30', '09-30', '12-31']


def _company(sym, years=(2023, 2024, 2025), rev=100.0, gp=40.0, op=20.0, ni=10.0, ocf=15.0,
             capex=5.0, equity=200.0, assets=500.0, debt=120.0, cash=20.0, growth=0.0):
    """Quarterly rows (Q1–Q4) per year; flows grow by ``growth`` a year."""
    rows = []
    for k, y in enumerate(years):
        f = (1.0 + growth) ** k
        for i, md in enumerate(QUARTER_ENDS, 1):
            rec = {c: np.nan for c in COLS}
            rec.update(symbol=sym, period_end=pd.Timestamp(f'{y}-{md}'), period_type=f'Q{i}',
                       fiscal_year=y, revenue=rev * f, gross_profit=gp * f,
                       operating_income=op * f, net_income=ni * f,
                       operating_cash_flow=ocf * f, capex=capex * f, free_cash_flow=np.nan,
                       total_equity=equity, total_assets=assets, total_debt=debt,
                       cash_and_equivalents=cash, shares_outstanding=100.0)
            rows.append(rec)
    return rows


def _fund(*companies):
    return pd.DataFrame([r for c in companies for r in c], columns=COLS)


def _last(table, sym):
    return table[table.symbol == sym].sort_values('period_end').iloc[-1]


def test_margins_returns_leverage():
    t = fm.metrics_table(_fund(_company('A')))
    assert list(t.columns) == fm.METRIC_COLUMNS
    r = _last(t, 'A')
    assert r['gross_margin'] == pytest.approx(0.4)
    assert r['operating_margin'] == pytest.approx(0.2)
    assert r['net_margin'] == pytest.approx(0.1)
    assert r['fcf_margin'] == pytest.approx((15 - 5) / 100)         # FCF from OCF − capex
    assert r['roe'] == pytest.approx(40 / 200)                      # TTM NI ÷ avg equity
    assert r['roa'] == pytest.approx(40 / 500)
    assert r['net_debt'] == pytest.approx(100)
    assert r['net_debt_to_op_income'] == pytest.approx(100 / 80)
    assert r['ocf_to_net_income'] == pytest.approx(60 / 40)


def test_growth_year_on_year():
    t = fm.metrics_table(_fund(_company('G', growth=0.10, op=-20.0)))
    r = _last(t, 'G')
    assert r['revenue_growth'] == pytest.approx(0.10)
    assert r['op_income_growth'] == pytest.approx(-0.10)            # deeper loss: (−88+80)/80
    first = t[t.symbol == 'G'].sort_values('period_end').iloc[3]   # first full TTM
    assert np.isnan(first['revenue_growth'])                        # no year-earlier TTM


def test_average_balance_uses_year_earlier():
    rows = _company('E')
    for rec in rows:
        if rec['period_end'].year == 2025:
            rec['total_equity'] = 300.0
    r = _last(fm.metrics_table(_fund(rows)), 'E')
    assert r['roe'] == pytest.approx(40 / 250)                      # (300 + 200) / 2


def test_nan_guards():
    bank = _company('B', gp=np.nan, op=np.nan)
    loss = _company('L', ni=-10.0, equity=-50.0)
    t = fm.metrics_table(_fund(bank, loss))
    b, l_ = _last(t, 'B'), _last(t, 'L')
    assert np.isnan(b['gross_margin']) and np.isnan(b['operating_margin'])
    assert np.isnan(b['net_debt_to_op_income'])
    assert b['net_margin'] == pytest.approx(0.1)
    assert np.isnan(l_['roe'])                                      # negative equity
    assert np.isnan(l_['ocf_to_net_income'])                        # loss
    assert l_['net_margin'] == pytest.approx(-0.1)


def test_empty():
    assert list(fm.metrics_table(pd.DataFrame(columns=COLS)).columns) == fm.METRIC_COLUMNS


def _data(fund, members):
    idx = pd.bdate_range('2025-01-01', '2026-03-31')
    closes = pd.DataFrame([(s, d, 10.0) for s in members for d in idx],
                          columns=['symbol', 'date', 'close'])
    return mc.ComparisonData(list_name='core', members=pd.DataFrame({'symbol': members}),
                             closes=closes, benchmark_closes=pd.DataFrame(),
                             tags=pd.DataFrame(columns=['symbol', 'category', 'tag']),
                             fundamentals=fund)


def test_snapshot_is_point_in_time_and_ranked():
    fund = _fund(_company('A'), _company('B', op=40.0, debt=400.0), _company('OLD', years=(2022,)))
    data = _data(fund, ['A', 'B', 'OLD', 'NONE'])
    snap = fm.metrics_snapshot(data, as_of='2026-03-31')
    s = snap.set_index('symbol')
    # 2025-12-31 is the FY-coincident Q4: known 75 days later, by 2026-03-16
    assert s.loc['A', 'period_end'] == pd.Timestamp('2025-12-31')
    early = fm.metrics_snapshot(data, as_of='2026-02-01').set_index('symbol')
    assert early.loc['A', 'period_end'] == pd.Timestamp('2025-09-30')   # Q4 not known yet
    assert np.isnan(s.loc['OLD', 'operating_margin'])                   # too old (> 450 days)
    assert np.isnan(s.loc['NONE', 'roe'])
    assert s.loc['B', 'operating_margin_rank'] == 1.0                   # higher is better
    assert s.loc['A', 'net_debt_rank'] == 1.0                           # lower debt is better


def test_cli_metrics(monkeypatch):
    from click.testing import CliRunner
    import main
    from price_models import valuation_score as vs
    fund = _fund(_company('A'), _company('B', op=40.0))
    monkeypatch.setattr(vs, 'load_universe', lambda conn, names: _data(fund, ['A', 'B']))

    class _Conn:
        def set_session(self, **k):
            pass

        def close(self):
            pass

    monkeypatch.setattr('psycopg2.connect', lambda **k: _Conn())
    res = CliRunner().invoke(main.cli, ['--no-log-file', 'metrics', '--as-of', '2026-03-31'],
                             env={'COLUMNS': '200'})
    assert res.exit_code == 0, res.output
    assert res.output.index('│ B') < res.output.index('│ A')         # sorted by op margin
    assert '40.0%' in res.output and '20.0%' in res.output


def test_year_end_growth_compares_full_years_as_restated():
    # 2024 was restated from 400 to 300 after a spin-off; its quarters weren't.
    rows = _company('S', rev=100.0)
    for r in rows:
        if r['fiscal_year'] == 2025:
            r['revenue'] = 90.0
    for y, rev in ((2024, 300.0), (2025, 360.0)):
        rows.append({**rows[3], 'period_end': pd.Timestamp(f'{y}-12-31'), 'period_type': 'FY',
                     'fiscal_year': y, 'revenue': rev, 'operating_income': 80.0})
    f = _fund(rows)
    assert _last(fm.metrics_table(f), 'S')['revenue_growth'] == pytest.approx(0.20)
    growth = vs.growth_table(f).set_index('period_end')['revenue_growth']
    assert growth[pd.Timestamp('2025-12-31')] == pytest.approx(0.20)
    # Between year ends there is only the sum of the quarters.
    assert growth[pd.Timestamp('2025-09-30')] == pytest.approx(370 / 400 - 1)
