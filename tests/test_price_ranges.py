"""Price-movement range model (``price_ranges``).

DB-free: seeded synthetic series with known behaviour (constant returns,
i.i.d. random walks, a stock built from a market factor).
"""
import numpy as np
import pandas as pd
import pytest

from price_models import market_comparison as mc
from price_models import price_ranges as pr
def _walk(n_days=1000, sd=0.012, seed=3, start='2020-01-01', drift=0.0003):
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range(start, periods=n_days)
    return pd.Series(100 * np.cumprod(1 + rng.normal(drift, sd, n_days)), index=idx)


# --------------------------------------------------------------- bootstrap
def test_bootstrap_growth_shape_seed_and_constant_returns():
    r = np.full(60, 0.01)
    g = pr.bootstrap_growth(r, 13, n_sims=50)
    assert g.shape == (50, 13)
    assert g[:, -1] == pytest.approx(np.full(50, 1.01 ** 13))
    noisy = np.random.default_rng(1).normal(0, 0.02, 100)
    a = pr.bootstrap_growth(noisy, 13, 200, rng=np.random.default_rng(7))
    b = pr.bootstrap_growth(noisy, 13, 200, rng=np.random.default_rng(7))
    assert np.array_equal(a, b)


def test_cone_starts_at_price_and_is_ordered():
    noisy = np.random.default_rng(2).normal(0.002, 0.03, 156)
    c = pr.cone(50.0, noisy, 13)
    assert list(c.columns) == ['p10', 'p25', 'p50', 'p75', 'p90']
    assert c.loc[0].tolist() == [50.0] * 5
    assert len(c) == 14
    assert (c.diff(axis=1).iloc[1:, 1:] >= 0).all(axis=None)          # p10 <= ... <= p90
    assert (c['p90'] - c['p10']).iloc[1:].is_monotonic_increasing      # cone widens


def test_terminal_width_matches_normal_theory_roughly():
    r = np.random.default_rng(4).normal(0.0, 0.02, 156)
    tq = pr.terminal_quantiles(100.0, r, 13, n_sims=4000)
    width = (tq['p90'] - tq['p10']) / 100
    assert width == pytest.approx(2 * 1.2816 * 0.02 * np.sqrt(13), rel=0.25)


# ----------------------------------------------------------------- stretch
def test_stretch_sign_and_percentile():
    p = _walk(800)
    p.iloc[-1] = p.iloc[-60:].max() * 1.15          # a sharp jump on the last day
    z = pr.stretch(p, 50)
    assert z.iloc[-1] > 2
    assert pr.stretch_percentile(z, p.index[-1]) == 1.0
    p2 = p.copy()
    p2.iloc[-1] = p.iloc[-60:].min() * 0.85
    assert pr.stretch(p2, 50).iloc[-1] < -2


def test_stretch_needs_full_window():
    z = pr.stretch(_walk(300), 200)
    assert z.iloc[:199].isna().all() and z.iloc[-1] == z.iloc[-1]


# ------------------------------------------------- residuals & calibration
def test_residual_returns_strip_beta_times_benchmark():
    idx = pd.date_range('2024-01-05', periods=5, freq='W-FRI')
    b = pd.Series([0.01, -0.02, 0.03, 0.0, 0.01], index=idx)
    e = pd.Series([0.001, 0.0, -0.002, 0.003, 0.0], index=idx)
    assert pr.residual_returns(1.5 * b + e, b, 1.5).tolist() == pytest.approx(e.tolist())


def test_calibration_of_a_random_walk_is_near_eighty_percent():
    cal = pr.calibration(_walk(2500, sd=0.015, seed=11), step=2)
    assert cal['tests'] > 100
    assert 0.65 <= cal['coverage'] <= 0.92
    assert cal['coverage'] + cal['below_share'] + cal['above_share'] == pytest.approx(1.0)


# --------------------------------------------------------------- snapshot
@pytest.fixture
def data():
    n = 1100
    idx = pd.bdate_range('2021-01-04', periods=n)
    rng = np.random.default_rng(5)
    mkt = rng.normal(0.0003, 0.01, n)
    spy = 400 * np.cumprod(1 + mkt)
    tight = 50 * np.cumprod(1 + 1.0 * mkt + rng.normal(0, 0.002, n))   # mostly market
    loose = 50 * np.cumprod(1 + 0.3 * mkt + rng.normal(0, 0.02, n))    # mostly its own
    short = 50 * np.cumprod(1 + rng.normal(0, 0.01, n))
    rows = ([('TIGHT', d, p) for d, p in zip(idx, tight)]
            + [('LOOSE', d, p) for d, p in zip(idx, loose)]
            + [('SHORT', d, p) for d, p in list(zip(idx, short))[-150:]])
    return mc.ComparisonData(
        'core', pd.DataFrame({'symbol': ['TIGHT', 'LOOSE', 'SHORT']}),
        pd.DataFrame(rows, columns=['symbol', 'date', 'close']),
        pd.DataFrame([('SPY', d, p) for d, p in zip(idx, spy)],
                     columns=['symbol', 'date', 'close']),
        pd.DataFrame(columns=['symbol', 'category', 'tag']), pd.DataFrame())


def test_range_snapshot(data):
    s = pr.range_snapshot(data, n_sims=500).set_index('symbol')
    assert list(s.reset_index().columns) == pr.RANGE_COLUMNS
    t, lo = s.loc['TIGHT'], s.loc['LOOSE']
    for row in (t, lo):
        q = [row[f'3m_{k}'] for k in ('p10', 'p25', 'p50', 'p75', 'p90')]
        assert q == sorted(q)
        assert row['1m_width'] < row['3m_width'] < row['6m_width']
    assert t['beta'] == pytest.approx(1.0, abs=0.15)
    assert t['market_share_3m'] > 0.8 > 0.3 > lo['market_share_3m']
    assert lo['3m_width'] > t['3m_width']
    assert 0 <= t['calibration_3m'] <= 1 and t['calibration_tests'] > 10
    short = s.loc['SHORT']
    assert short['weeks_used'] < pr.MIN_WEEKS and np.isnan(short['3m_p50'])


def test_range_snapshot_is_seeded_and_benchmark_optional(data):
    a = pr.range_snapshot(data, n_sims=300, with_calibration=False, symbols=['TIGHT'])
    b = pr.range_snapshot(data, n_sims=300, with_calibration=False, symbols=['TIGHT'])
    pd.testing.assert_frame_equal(a, b)
    none = pr.range_snapshot(data, benchmark=None, n_sims=300, with_calibration=False,
                             symbols=['TIGHT'])
    assert np.isnan(none.loc[0, 'beta']) and not np.isnan(none.loc[0, '3m_p50'])


def test_range_cone_dates_and_errors(data):
    c = pr.range_cone(data, 'TIGHT', '1m', n_sims=300)
    assert len(c) == 5 and c.index[0] == data.prices.index[-1]
    assert all(d.weekday() == 4 for d in c.index[1:])
    with pytest.raises(KeyError):
        pr.range_cone(data, 'ZZ')
    with pytest.raises(ValueError):
        pr.range_cone(data, 'TIGHT', '2y')
    assert pr.range_cone(data, 'SHORT').empty
