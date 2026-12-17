"""Composite valuation score (``price_models.valuation_score``).

DB-free: hand-built rank frames for the combining rules, small fundamentals
tables for growth, a random-walk universe to check momentum against
``relative_metrics``, and a synthetic ``ComparisonData`` for the full table.
"""
import numpy as np
import pandas as pd
import pytest

from price_models import backtest as bt
from price_models import market_comparison as mc
from price_models import valuation_score as vs

COLS = mc.FUNDAMENTAL_COLUMNS

#: fixtures below use 100 shares per company for readable maths
pytestmark = pytest.mark.usefixtures('unit_scale_shares')


# ------------------------------------------------------------- weights
def test_normalise_weights():
    assert vs.normalise_weights() == pytest.approx({p: 1 / 3 for p in vs.PILLARS})
    w = vs.normalise_weights({'value': 40, 'momentum': 30, 'growth': 30})
    assert w == pytest.approx({'value': 0.4, 'momentum': 0.3, 'growth': 0.3})
    assert vs.normalise_weights({'value': 1})['growth'] == 0.0
    with pytest.raises(ValueError):
        vs.normalise_weights({'quality': 1})
    with pytest.raises(ValueError):
        vs.normalise_weights({'value': 0})


# ------------------------------------------------------------ combining
def _ranks(**cols):
    df = pd.DataFrame(cols, index=['A', 'B', 'C'][:len(next(iter(cols.values())))])
    return df.reindex(columns=list(vs.FACTORS))


def test_pillars_average_their_factors_and_points_sum_to_score():
    r = _ranks(upside=[1.0, 0.5], cheap_vs_peers=[0.5, 0.5], cheap_vs_history=[0.0, 0.5],
               excess_6m=[1.0, 0.0], excess_1y=[0.0, 0.0],
               revenue_growth=[1.0, 1.0], eps_growth=[1.0, 1.0], fcf_margin=[1.0, 1.0])
    out = vs.combine(r)
    a = out.loc['A']
    assert (a['value_score'], a['momentum_score'], a['growth_score']) == pytest.approx((0.5, 0.5, 1.0))
    assert a['score'] == pytest.approx(100 * (0.5 + 0.5 + 1.0) / 3)
    assert sum(a[f'{p}_points'] for p in vs.PILLARS) == pytest.approx(a['score'])
    assert a['coverage'] == 'full'
    assert out['score_rank'].tolist() == [1.0, 2.0]


def test_missing_pillar_renormalises_and_unscored_rules():
    r = _ranks(upside=[0.6, np.nan, 0.9], excess_6m=[0.3, 0.9, np.nan],
               revenue_growth=[np.nan, 0.9, np.nan])
    out = vs.combine(r)
    # A: value + momentum = 2/3 of the weight (>= 0.6), growth missing
    assert out.at['A', 'score'] == pytest.approx(100 * (0.6 + 0.3) / 2)
    assert out.at['A', 'growth_points'] == 0.0
    assert out.at['A', 'coverage'] == 'no growth'
    # B: no value pillar -> unscored, whatever else it has
    assert np.isnan(out.at['B', 'score']) and out.at['B', 'coverage'] == 'unscored: no value'
    assert np.isnan(out.at['B', 'value_points'])
    # C: value only = 1/3 of the weight < 0.6
    assert np.isnan(out.at['C', 'score']) and out.at['C', 'coverage'] == 'unscored: 33% of weight'
    # unscored stocks don't take a rank
    assert out['score_rank'].dropna().tolist() == [1.0]


def test_custom_weights_change_the_mix():
    r = _ranks(upside=[1.0, 0.0], excess_6m=[0.0, 1.0], revenue_growth=[0.5, 0.5])
    even = vs.combine(r)
    tilted = vs.combine(r, {'value': 60, 'momentum': 20, 'growth': 20})
    assert even.at['A', 'score'] == pytest.approx(even.at['B', 'score'])
    assert tilted.at['A', 'score'] > tilted.at['B', 'score']


# ---------------------------------------------------------------- ranks
def test_factor_ranks_orientation_and_cheapness_average():
    raw = pd.DataFrame(np.nan, index=['A', 'B', 'C'], columns=vs.RAW_COLUMNS)
    raw['upside'] = [0.5, 0.0, -0.2]
    raw['pe_vs_peers'] = [-0.5, 0.0, 0.5]            # A cheapest on P/E ...
    raw['ps_vs_peers'] = [0.2, 0.0, np.nan]          # ... dearest on P/S; C has no P/S
    raw['excess_6m'] = [0.1, 0.3, -0.1]
    raw['eps_growth'] = [np.nan, 1.0, -1.0]
    r = vs.factor_ranks(raw)
    assert r['upside'].tolist() == pytest.approx([1.0, 2 / 3, 1 / 3])
    # per-multiple ranks: P/E A=1, B=2/3, C=1/3; P/S A=0.5, B=1 -> means .75, .833, .333
    assert r['cheap_vs_peers'].tolist() == pytest.approx([2 / 3, 1.0, 1 / 3])
    assert r['cheap_vs_history'].isna().all()
    assert r['excess_6m'].idxmax() == 'B' and np.isnan(r.at['A', 'eps_growth'])


# --------------------------------------------------------------- growth
def _row(sym, end, ptype, **vals):
    base = {c: np.nan for c in COLS}
    base.update(symbol=sym, period_end=pd.Timestamp(end), period_type=ptype,
                fiscal_year=pd.Timestamp(end).year, shares_outstanding=100.0)
    base.update(vals)
    return base


def _quarters(sym, years, revenue, net_income, fcf=None):
    """Calendar quarters with constant per-quarter figures per year."""
    rows = []
    for y in years:
        for i, md in enumerate(['03-31', '06-30', '09-30', '12-31'], 1):
            rows.append(_row(sym, f'{y}-{md}', f'Q{i}', revenue=revenue[y],
                             net_income=net_income[y],
                             free_cash_flow=(fcf or {}).get(y, np.nan)))
    return rows


def test_growth_table_yoy_and_loss_to_profit():
    rows = (_quarters('G', (2022, 2023), {2022: 100.0, 2023: 110.0}, {2022: 10.0, 2023: 15.0},
                      {2022: 20.0, 2023: 22.0})
            + _quarters('L', (2022, 2023), {2022: 50.0, 2023: 50.0}, {2022: -5.0, 2023: 5.0}))
    g = vs.growth_table(pd.DataFrame(rows, columns=COLS))
    last = g[g['period_end'] == pd.Timestamp('2023-12-31')].set_index('symbol')
    assert last.at['G', 'revenue_growth'] == pytest.approx(0.10)
    assert last.at['G', 'eps_growth'] == pytest.approx(0.50)
    assert last.at['G', 'fcf_margin'] == pytest.approx(0.20)
    # EPS -0.2 -> +0.2: (0.2 - (-0.2)) / 0.2 = +2, not a negative ratio
    assert last.at['L', 'eps_growth'] == pytest.approx(2.0)
    assert last.at['L', 'revenue_growth'] == pytest.approx(0.0)
    # the first TTM rows have no prior year
    first = g[g['period_end'] == pd.Timestamp('2022-12-31')]
    assert first['revenue_growth'].isna().all()


def test_scaled_change_edge_cases():
    assert vs.scaled_change(1.0, 0.0) != vs.scaled_change(1.0, 0.0)   # NaN
    assert vs.scaled_change(-2.0, -1.0) == pytest.approx(-1.0)        # deeper loss = worse
    assert np.isnan(vs.scaled_change(np.nan, 1.0))


# ------------------------------------------------------------- momentum
def _walk(n=8, days=700, seed=3):
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range('2022-01-03', periods=days)
    prices = pd.DataFrame(100 * np.exp(np.cumsum(rng.normal(0, 0.01, (days, n)), axis=0)),
                          index=idx, columns=[f'S{k}' for k in range(n)])
    prices.iloc[:300, 0] = np.nan          # S0 starts late (no 1y window at first)
    prices.iloc[400:420, 1] = np.nan       # S1 has a gap
    closes = prices.stack().rename('close').reset_index()
    closes.columns = ['date', 'symbol', 'close']
    return mc.ComparisonData(
        'core', pd.DataFrame({'symbol': prices.columns}), closes[['symbol', 'date', 'close']],
        pd.DataFrame(columns=['symbol', 'date', 'close']),
        pd.DataFrame(columns=['symbol', 'category', 'tag']), pd.DataFrame(columns=COLS))


def test_loo_universe_matches_universe_returns_exclude():
    data = _walk()
    loo = vs.loo_universe_returns(data.returns)
    for sym in ('S0', 'S1', 'S5'):
        ref = mc.universe_returns(data.returns, exclude=[sym])
        pd.testing.assert_series_equal(loo[sym], ref, check_names=False)


@pytest.mark.parametrize('as_of', ['2023-06-30', '2024-09-06'])
def test_momentum_matches_relative_metrics(as_of):
    data = _walk()
    mine = vs.momentum_factors(data, pd.Timestamp(as_of))
    ref = mc.relative_metrics(data, 'universe', as_of=as_of).set_index('symbol')
    for w in vs.MOMENTUM_WINDOWS:
        pd.testing.assert_series_equal(mine[f'excess_{w}'], ref[f'excess_{w}'],
                                       check_names=False)


# ------------------------------------------------------- full table
def _company(sym, k):
    """Stock k: P/E rises with k (price 10k, same earnings), revenue grows k% a
    year at a constant 8% FCF margin."""
    rows = []
    for y in (2021, 2022, 2023):
        rev = 100.0 * (1 + 0.01 * k) ** (y - 2021)
        for i, md in enumerate(['03-31', '06-30', '09-30', '12-31'], 1):
            rows.append(_row(sym, f'{y}-{md}', f'Q{i}', revenue=rev, net_income=10.0,
                             free_cash_flow=0.08 * rev, total_equity=500.0, total_debt=100.0,
                             cash_and_equivalents=50.0))
    return rows


def _universe(n=6, foreign=True):
    dates = pd.bdate_range('2022-01-03', '2024-06-28')
    syms = [f'P{k}' for k in range(1, n + 1)] + (['F'] if foreign else [])
    closes = [(s, d, 10.0 * k * (1 + 0.0002 * k) ** i)
              for k, s in enumerate(syms, 1) for i, d in enumerate(dates)]
    fund = [r for k, s in enumerate(syms[:n], 1) for r in _company(s, k)]
    return mc.ComparisonData(
        list_name='core',
        members=pd.DataFrame({'symbol': syms, 'name': [f'{s} Inc' for s in syms],
                              'lists': ['core'] * (len(syms) - 1) + ['core, holdings']}),
        closes=pd.DataFrame(closes, columns=['symbol', 'date', 'close']),
        benchmark_closes=pd.DataFrame(columns=['symbol', 'date', 'close']),
        tags=pd.DataFrame([(s, 'industry', 'x') for s in syms],
                          columns=['symbol', 'category', 'tag']),
        fundamentals=pd.DataFrame(fund, columns=COLS))


def test_score_table_shape_order_and_unscored_foreign_filer():
    t = vs.score_table(_universe())
    assert list(t.columns) == vs.SCORE_COLUMNS
    assert t['as_of'].iat[0] == pd.Timestamp('2024-06-28')
    # F has prices but no fundamentals: unscored, last, still listed with context
    assert t['symbol'].iat[-1] == 'F' and np.isnan(t['score'].iat[-1])
    assert t['coverage'].iat[-1] == 'unscored: no value'
    assert t.set_index('symbol').at['F', 'lists'] == 'core, holdings'
    scored = t.dropna(subset=['score'])
    assert len(scored) == 6 and scored['score'].is_monotonic_decreasing
    assert (scored['coverage'] == 'full').all()
    points = scored[[f'{p}_points' for p in vs.PILLARS]].sum(axis=1)
    np.testing.assert_allclose(points, scored['score'])
    # cheapest (P1) has the best value pillar; fastest grower (P6) the best growth
    s = t.set_index('symbol')
    assert s['value_score'].idxmax() == 'P1' and s['growth_score'].idxmax() == 'P6'
    assert s['momentum_score'].idxmax() in ('P6', 'F')


def test_score_is_point_in_time():
    data = _universe()
    early = vs.score_table(data, as_of='2023-03-01').set_index('symbol')
    # in March 2023 the 2022 Q4 filing isn't known yet (45/75-day lag), so the
    # newest TTM growth is the 2022 Q3 figure
    g = vs.growth_table(data.fundamentals)
    known = g[g['known_from'] <= pd.Timestamp('2023-03-01')]
    newest = known.sort_values('period_end').groupby('symbol').last()
    assert early.at['P3', 'revenue_growth'] == pytest.approx(newest.at['P3', 'revenue_growth'])


def test_entry_label():
    assert vs.entry_label(0.85) == 'stretched'
    assert vs.entry_label(0.5) == 'normal'
    assert vs.entry_label(0.1) == 'pulled back'
    assert vs.entry_label(np.nan) is None


# --------------------------------------------------------- combining lists
def test_combine_comparison_data_unions_symbols():
    a, b = _universe(n=3, foreign=False), _universe(n=2, foreign=False)
    a.members['lists'] = None
    a = mc.ComparisonData('core', a.members.drop(columns='lists'), a.closes,
                          a.benchmark_closes, a.tags, a.fundamentals)
    b = mc.ComparisonData('holdings', b.members.drop(columns='lists'), b.closes,
                          b.benchmark_closes, b.tags, b.fundamentals)
    c = mc.combine_comparison_data([a, b])
    assert c.list_name == 'core+holdings'
    assert c.members.set_index('symbol')['lists'].to_dict() == {
        'P1': 'core, holdings', 'P2': 'core, holdings', 'P3': 'core'}
    assert len(c.closes) == len(a.closes)
    assert len(c.fundamentals) == len(a.fundamentals)
    assert list(c.prices.columns) == ['P1', 'P2', 'P3']


# --------------------------------------------------------------- backtest
def test_rank_backtest_generic_signal_name():
    idx = pd.bdate_range('2023-01-02', periods=300)
    t = np.arange(300)
    prices = pd.DataFrame({f'S{k}': 10 * np.exp(0.0005 * k * t) for k in range(1, 7)}, index=idx)
    signal = pd.DataFrame({c: float(k) for k, c in enumerate(prices.columns, 1)}, index=idx)
    res = bt.rank_backtest(signal, prices, horizon_bars=21, buckets=3, min_stocks=6,
                           signal_name='score')
    assert res['summary']['mean_ic'] == pytest.approx(1.0)
    assert 'mean_score' in res['by_bucket'].columns


def test_score_backtest_runs_on_synthetic_universe():
    out = vs.score_backtest(_universe(), horizons=(21,), min_stocks=5)
    assert set(out['signal']) == {'score', 'value_score', 'momentum_score', 'growth_score'}
    assert (out['dates'] > 0).all()


# -------------------------------------------------------------------- CLI
def test_cli_weights_parsing():
    import click
    from main import _parse_weights
    assert _parse_weights(None) is None
    assert _parse_weights('value=40, momentum=30,growth=30') == {
        'value': 40.0, 'momentum': 30.0, 'growth': 30.0}
    for bad in ('value', 'value=x'):
        with pytest.raises(click.BadParameter):
            _parse_weights(bad)


def test_cli_score_renders_missing_entry(monkeypatch):
    """`rosmerta score` must render NaN context cells (crashed on 2026-12-17 with
    --weights value=2, when a top stock had no stretch history)."""
    from click.testing import CliRunner
    import psycopg2
    import main

    data = _universe()
    table = vs.score_table(data)
    table.loc[0, 'entry'] = np.nan                 # as pandas stores a missing label

    class _Conn:
        def set_session(self, **kw):
            pass

        def close(self):
            pass

    monkeypatch.setattr(psycopg2, 'connect', lambda **kw: _Conn())
    monkeypatch.setattr(main, 'get_db_config', lambda *a, **k: {})
    monkeypatch.setattr(vs, 'load_universe', lambda conn, lists: data)
    monkeypatch.setattr(vs, 'score_table', lambda d, weights=None, as_of=None: table)
    res = CliRunner().invoke(main.cli, ['score', '--top', '3', '--weights', 'value=2'])
    assert res.exit_code == 0, res.output
    assert 'Valuation score' in res.output and '—' in res.output
