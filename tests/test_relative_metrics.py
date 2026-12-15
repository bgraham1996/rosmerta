"""Asset vs market relative metrics (``market_comparison``, second half).

DB-free: synthetic return series with known answers, and a synthetic
``ComparisonData`` for the per-stock table.
"""
import numpy as np
import pandas as pd
import pytest

from price_models import market_comparison as mc
def _bench(n=600, seed=1, sd=0.01):
    rng = np.random.default_rng(seed)
    return pd.Series(rng.normal(0.0003, sd, n), index=pd.bdate_range('2022-01-03', periods=n))


# ---------------------------------------------------------------- windows
def test_window_return_compounds_over_half_open_window():
    r = pd.Series([0.0, 0.10, 0.10, -0.5], index=pd.bdate_range('2024-01-01', periods=4))
    assert mc.window_return(r, '2024-01-01', '2024-01-03') == pytest.approx(0.21)
    assert mc.window_return(r, '2024-01-01', '2024-01-04') == pytest.approx(-0.395)


def test_window_return_nan_for_short_history_or_stale_series():
    r = pd.Series(0.01, index=pd.bdate_range('2024-03-01', periods=60))
    assert np.isnan(mc.window_return(r, '2024-01-01', '2024-05-20'))   # starts too late
    assert np.isnan(mc.window_return(r, '2024-03-01', '2024-07-01'))   # ends too early
    assert not np.isnan(mc.window_return(r, '2024-02-27', '2024-05-20'))


def test_weekly_returns_compound_and_drop_empty_weeks():
    idx = pd.to_datetime(['2024-01-01', '2024-01-02', '2024-01-15'])
    w = mc.weekly_returns(pd.Series([0.1, 0.1, 0.05], index=idx))
    assert w.tolist() == pytest.approx([0.21, 0.05])       # empty week of the 8th dropped


# --------------------------------------------------------- relative strength
def test_relative_strength_line():
    idx = pd.bdate_range('2024-01-01', periods=3)
    s = pd.Series([np.nan, 0.10, 0.0], index=idx)
    b = pd.Series([np.nan, 0.05, 0.0], index=idx)
    rs = mc.relative_strength(s, b)
    assert rs.tolist() == pytest.approx([110 / 105 * 100] * 2)
    # half-open window: the first day's move is outside (start, end]
    assert mc.relative_strength(s, b, start=idx[1]).tolist() == pytest.approx([100.0])


def test_drawdown_counts_a_fall_from_the_start():
    r = pd.Series([-0.5, 0.2], index=pd.bdate_range('2024-01-01', periods=2))
    assert mc._drawdown_from_returns(r) == pytest.approx(-0.5)


def test_max_drawdown():
    assert mc.max_drawdown(pd.Series([100, 120, 90, 130, 65])) == pytest.approx(-0.5)
    assert np.isnan(mc.max_drawdown(pd.Series([], dtype=float)))


# ------------------------------------------------------------ risk metrics
def test_risk_metrics_double_the_benchmark():
    b = _bench()
    s = 2 * b
    m = mc.risk_metrics(s, b, b.index[-1])
    assert m['weeks'] >= mc.MIN_WEEKS
    assert m['beta'] == pytest.approx(2.0, rel=0.03)
    assert m['correlation'] == pytest.approx(1.0, abs=1e-3)
    assert m['volatility_ratio'] == pytest.approx(2.0, rel=0.03)
    assert m['up_capture'] == pytest.approx(2.0, rel=0.05)
    assert m['down_capture'] == pytest.approx(2.0, rel=0.05)
    assert m['max_drawdown'] < m['benchmark_max_drawdown'] < 0


def test_risk_metrics_alpha_from_a_constant_daily_edge():
    b = _bench()
    s = b + 0.001                      # ~0.1% a day on top of the benchmark
    m = mc.risk_metrics(s, b, b.index[-1])
    assert m['beta'] == pytest.approx(1.0, rel=0.03)
    assert m['alpha'] == pytest.approx(0.001 * 5 * 52, rel=0.15)


def test_risk_metrics_too_few_weeks_gives_nan_but_drawdowns():
    b = _bench(n=100)
    m = mc.risk_metrics(b, b, b.index[-1])
    assert m['weeks'] < mc.MIN_WEEKS and np.isnan(m['beta'])
    assert m['max_drawdown'] == pytest.approx(m['benchmark_max_drawdown'])


def test_rolling_beta_settles_at_two():
    b = _bench()
    rb = mc.rolling_beta(2 * b, b)
    assert rb.dropna().iloc[-1] == pytest.approx(2.0, rel=0.05)
    assert rb.iloc[: mc.MIN_WEEKS - 1].isna().all()


# ------------------------------------------------------------ per-stock table
@pytest.fixture
def data():
    """Four years of daily closes: a market factor + per-stock tilt."""
    n = 1040
    dates = pd.bdate_range('2021-01-04', periods=n)
    rng = np.random.default_rng(7)
    mkt = rng.normal(0.0003, 0.01, n)
    specs = {'HI': (1.5, 0.0004), 'LO': (0.5, 0.0), 'MID': (1.0, 0.0002),
             'NEW': (1.0, 0.0)}
    rows = []
    for sym, (beta, edge) in specs.items():
        r = beta * mkt + edge + rng.normal(0, 0.004, n)
        px = 50 * np.cumprod(1 + r)
        for i, (d, p) in enumerate(zip(dates, px)):
            if sym == 'NEW' and i < n - 150:          # ~7 months of history
                continue
            rows.append((sym, d, p))
    spy = [('SPY', d, p) for d, p in zip(dates, 400 * np.cumprod(1 + mkt))]
    tags = pd.DataFrame([(s, 'sector', 'x') for s in specs],
                        columns=['symbol', 'category', 'tag'])
    return mc.ComparisonData(
        list_name='core',
        members=pd.DataFrame({'symbol': list(specs)}),
        closes=pd.DataFrame(rows, columns=['symbol', 'date', 'close']),
        benchmark_closes=pd.DataFrame(spy, columns=['symbol', 'date', 'close']),
        tags=tags,
        fundamentals=pd.DataFrame(columns=['symbol', 'period_end', 'period_type',
                                           'fiscal_year', 'eps_diluted',
                                           'free_cash_flow', 'shares_outstanding']),
    )


def test_relative_metrics_against_spy(data):
    df = mc.relative_metrics(data, benchmark='SPY').set_index('symbol')
    assert list(df.reset_index().columns) == mc.RELATIVE_COLUMNS
    assert df.loc['HI', 'beta'] == pytest.approx(1.5, abs=0.15)
    assert df.loc['LO', 'beta'] == pytest.approx(0.5, abs=0.15)
    assert df.loc['HI', 'alpha'] > df.loc['LO', 'alpha']
    # excess = stock window return - SPY window return, by hand
    as_of = df.loc['HI', 'as_of']
    s = data.returns['HI']
    b = mc.daily_returns(data.benchmark_prices)['SPY']
    start = as_of - pd.DateOffset(years=1)
    assert df.loc['HI', 'excess_1y'] == pytest.approx(
        mc.window_return(s, start, as_of) - mc.window_return(b, start, as_of))
    # NEW has ~7 months: 6m window ok, 1y/3y NaN, too few weeks for beta
    assert not np.isnan(df.loc['NEW', 'excess_6m'])
    assert df.loc[['NEW'], ['excess_1y', 'excess_3y', 'beta']].isna().all(axis=None)
    ranks = df['excess_6m_rank']
    assert ranks.between(0, 1).all() and ranks.max() == 1.0
    assert df['rs_percentile_1y'].dropna().between(0, 1).all()


def test_relative_metrics_internal_benchmarks_leave_stock_out(data):
    uni = mc.relative_metrics(data, benchmark='universe', symbols=['HI'])
    b = mc.universe_returns(data.returns, exclude=['HI'])
    as_of = uni.loc[0, 'as_of']
    start = as_of - pd.DateOffset(months=3)
    expected = (mc.window_return(data.returns['HI'], start, as_of)
                - mc.window_return(b, start, as_of))
    assert uni.loc[0, 'excess_3m'] == pytest.approx(expected)
    peers = mc.relative_metrics(data, benchmark='peers', symbols=['HI'])
    assert peers.loc[0, 'benchmark'] == 'peers'
    # sector 'x' has 4 members < 5, so peers fall back to the universe
    assert peers.loc[0, 'excess_3m'] == pytest.approx(expected)


def test_relative_metrics_as_of_and_unknown_benchmark(data):
    as_of = pd.Timestamp('2023-06-30')
    df = mc.relative_metrics(data, benchmark='SPY', as_of=as_of, symbols=['HI'])
    assert df.loc[0, 'as_of'] == as_of
    assert df.loc[0, 'weeks'] <= 2 * 52 + 1
    with pytest.raises(KeyError, match='benchmarks_watchlist.sql'):
        mc.relative_metrics(data, benchmark='QQQ')
    assert mc.relative_metrics(data, symbols=[]).columns.tolist() == mc.RELATIVE_COLUMNS
