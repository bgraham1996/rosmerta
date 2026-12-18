"""Benchmark and peer-average series (``market_comparison``).

DB-free: pure functions on synthetic panels, plus the loader against a small
stub connection that answers the four watchlist queries.
"""
from datetime import date

import numpy as np
import pandas as pd
import pytest

from price_models import market_comparison as mc
def _dates(n, start='2024-01-01'):
    return pd.bdate_range(start, periods=n)


def _long(prices: dict, dates) -> pd.DataFrame:
    rows = [(sym, d, p) for sym, series in prices.items()
            for d, p in zip(dates, series) if p is not None]
    return pd.DataFrame(rows, columns=['symbol', 'date', 'close'])


# ------------------------------------------------------------------ panels
def test_close_panel_pivots_and_keeps_gaps():
    d = _dates(3)
    wide = mc.close_panel(_long({'A': [1, 2, 3], 'B': [10, None, 12]}, d))
    assert list(wide.columns) == ['A', 'B']
    assert np.isnan(wide.loc[d[1], 'B'])


def test_daily_returns_do_not_bridge_gaps():
    d = _dates(4)
    # A trades every day, so day 2 is a row; B has no close on it.
    r = mc.daily_returns(mc.close_panel(
        _long({'A': [1, 1, 1, 1], 'B': [10, None, 12, 15]}, d)))
    assert r['B'].isna().tolist() == [True, True, True, False]
    assert r['B'].iloc[3] == pytest.approx(0.25)


def test_suspect_moves_lists_big_days_largest_first():
    d = _dates(3)
    r = pd.DataFrame({'A': [np.nan, 0.6, 0.1], 'B': [np.nan, -0.82, 0.49]}, index=d)
    out = mc.suspect_moves(r)
    assert out['symbol'].tolist() == ['B', 'A']
    assert out['return'].tolist() == pytest.approx([-0.82, 0.6])
    assert mc.suspect_moves(r, threshold=0.9).empty


def test_index_from_returns_base_on_first_close_day():
    r = pd.Series([np.nan, 0.10, -0.50, np.nan, 0.20], index=_dates(5))
    idx = mc.index_from_returns(r)
    assert idx.tolist() == pytest.approx([100.0, 110.0, 55.0, 55.0, 66.0])


def test_index_from_returns_window_ignores_move_into_window():
    r = pd.Series([0.10, 0.10], index=_dates(2))
    assert mc.index_from_returns(r).tolist() == pytest.approx([100.0, 110.0])


def test_index_from_returns_all_nan():
    assert mc.index_from_returns(pd.Series([np.nan] * 3, index=_dates(3))).isna().all()


# ---------------------------------------------------------------- averages
@pytest.fixture
def rets():
    d = _dates(3)
    return pd.DataFrame({'A': [np.nan, 0.01, 0.02],
                         'B': [np.nan, 0.03, np.nan],
                         'C': [np.nan, 0.08, 0.04]}, index=d)


def test_equal_and_median(rets):
    eq = mc.average_returns(rets)
    assert np.isnan(eq.iloc[0])
    assert eq.iloc[1] == pytest.approx(0.04)
    assert eq.iloc[2] == pytest.approx(0.03)          # B missing: mean of A, C
    assert mc.average_returns(rets, 'median').iloc[1] == pytest.approx(0.03)


def test_exclude_and_min_constituents(rets):
    ex = mc.average_returns(rets, exclude=['C'])
    assert ex.iloc[1] == pytest.approx(0.02)
    assert ex.iloc[2] == pytest.approx(0.02)
    strict = mc.average_returns(rets, min_constituents=3)
    assert np.isnan(strict.iloc[2]) and strict.iloc[1] == pytest.approx(0.04)


def test_cap_weight_uses_previous_day_caps(rets):
    caps = pd.DataFrame({'A': [100.0, 900.0, 300.0],
                         'B': [300.0, 1.0, 1.0],
                         'C': [np.nan, 100.0, 100.0]}, index=rets.index)
    out = mc.average_returns(rets, 'cap', caps=caps)
    # day 1: weights from day 0 -> A 100, B 300, C unknown (left out)
    assert out.iloc[1] == pytest.approx((0.01 * 100 + 0.03 * 300) / 400)
    # day 2: weights from day 1 -> A 900, C 100 (B has no return)
    assert out.iloc[2] == pytest.approx((0.02 * 900 + 0.04 * 100) / 1000)


def test_cap_needs_caps_and_method_checked(rets):
    with pytest.raises(ValueError):
        mc.average_returns(rets, 'cap')
    with pytest.raises(ValueError):
        mc.average_returns(rets, 'mean')


# --------------------------------------------------------------- cap inputs
def test_shares_panel_applies_filing_lag_and_newest_period_wins(unit_scale_shares):
    f = pd.DataFrame({
        'symbol': ['A', 'A', 'A'],
        'period_end': pd.to_datetime(['2024-03-31', '2024-06-30', '2023-12-31']),
        'period_type': ['Q1', 'Q2', 'FY'],
        'fiscal_year': [2024, 2024, 2023],
        'eps_diluted': [np.nan] * 3, 'free_cash_flow': [np.nan] * 3,
        'shares_outstanding': [100.0, 90.0, 120.0],
    })
    dates = pd.DatetimeIndex(pd.to_datetime(
        ['2024-03-01', '2024-03-20', '2024-05-20', '2024-08-20']))
    s = mc.shares_panel(f, dates, ['A', 'B'])['A']
    # FY 2023 known 2024-03-15 (75d); Q1 known 2024-05-15; Q2 known 2024-08-14.
    assert np.isnan(s.iloc[0])
    assert s.tolist()[1:] == [120.0, 100.0, 90.0]


def test_shares_panel_late_fy_does_not_override_newer_quarter(unit_scale_shares):
    f = pd.DataFrame({
        'symbol': ['A', 'A'],
        'period_end': pd.to_datetime(['2024-03-31', '2024-01-31']),
        'period_type': ['Q1', 'FY'],
        'fiscal_year': [2024, 2024],
        'eps_diluted': [np.nan] * 2, 'free_cash_flow': [np.nan] * 2,
        'shares_outstanding': [100.0, 120.0],
    })
    # Q1 known 05-15; the FY (older period) only becomes known 04-15, before it.
    dates = pd.DatetimeIndex(pd.to_datetime(['2024-04-20', '2024-05-20']))
    s = mc.shares_panel(f, dates, ['A'])['A']
    assert s.tolist() == [120.0, 100.0]


# ------------------------------------------------------------- peer groups
def _tags():
    rows = []
    # pharma: 5 members (qualifies); devices: 2 (falls back to sector)
    for s in ['P1', 'P2', 'P3', 'P4', 'P5']:
        rows += [(s, 'industry', 'pharma'), (s, 'sector', 'healthcare')]
    for s in ['D1', 'D2']:
        rows += [(s, 'industry', 'devices'), (s, 'sector', 'healthcare')]
    # tech: 2 members, sector too small -> universe
    for s in ['T1', 'T2']:
        rows += [(s, 'industry', 'software'), (s, 'sector', 'technology')]
    # P1 also tagged in a small industry: the largest qualifying one wins
    rows.append(('P1', 'industry', 'biotech'))
    return pd.DataFrame(rows, columns=['symbol', 'category', 'tag'])


SYMS = ['P1', 'P2', 'P3', 'P4', 'P5', 'D1', 'D2', 'T1', 'T2', 'X1']


def test_resolve_peer_groups_fallback_chain():
    g = mc.resolve_peer_groups(_tags(), SYMS).set_index('symbol')
    assert (g.loc['P1', 'level'], g.loc['P1', 'group']) == ('industry', 'pharma')
    assert g.loc['P1', 'peers'] == ('P2', 'P3', 'P4', 'P5')
    assert (g.loc['D1', 'level'], g.loc['D1', 'group']) == ('sector', 'healthcare')
    assert g.loc['D1', 'group_size'] == 7 and 'D1' not in g.loc['D1', 'peers']
    assert (g.loc['T1', 'level'], g.loc['T1', 'group']) == ('universe', 'all')
    assert (g.loc['X1', 'level'], g.loc['X1', 'group_size']) == ('universe', 10)
    assert 'X1' not in g.loc['X1', 'peers']


def test_resolve_peer_groups_ignores_tagged_symbols_outside_universe():
    g = mc.resolve_peer_groups(_tags(), ['P1', 'P2', 'P3', 'P4']).set_index('symbol')
    # pharma now has 4 members in the universe -> sector (also 4) -> universe
    assert g.loc['P1', 'level'] == 'universe'


def test_peer_returns_leave_one_out_and_group_panel():
    d = _dates(2)
    r = pd.DataFrame({s: [np.nan, float(i)] for i, s in enumerate(SYMS, 1)}, index=d)
    groups = mc.resolve_peer_groups(_tags(), SYMS)
    p1 = mc.peer_returns(r, groups, 'P1')
    assert p1.iloc[1] == pytest.approx(np.mean([2, 3, 4, 5]))
    panel = mc.peer_return_panel(r, groups)
    assert panel.loc[d[1], 'X1'] == pytest.approx(np.mean(range(1, 10)))
    grp = mc.group_return_panel(r, _tags(), 'industry')
    assert list(grp.columns) == ['pharma']                  # only groups >= 5
    assert grp.loc[d[1], 'pharma'] == pytest.approx(3.0)    # P1..P5 all in
    with pytest.raises(KeyError):
        mc.peer_returns(r, groups, 'NOPE')


# ------------------------------------------------------------------ loader
class _StubCursor:
    def __init__(self, tables):
        self.t, self.rows = tables, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        s = " ".join(sql.split())
        lst = params[0]
        self.t['calls'].append(s[:40])
        if 'FROM stock_tags' in s:
            self.rows = self.t['tags'].get(lst, [])
        elif 'FROM price_bars' in s:
            self.rows = self.t['closes'].get(lst, [])
        elif 'FROM fundamentals' in s:
            self.rows = []
        elif 'SELECT s.symbol, s.name' in s:
            self.rows = self.t['members'].get(lst, [])
        else:
            raise AssertionError(s)

    def fetchall(self):
        return list(self.rows)


class _StubConn:
    def __init__(self, tables):
        self.tables = tables

    def cursor(self):
        return _StubCursor(self.tables)


@pytest.fixture
def stub():
    d = [date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)]
    closes = {'A': [10, 11, 12.1], 'B': [20, 20, 22], 'C': [5, 5.5, 5.5]}
    core = [(s, dd, p) for s, ps in closes.items() for dd, p in zip(d, ps)]
    bench = [('SPY', dd, p) for dd, p in zip(d, [100, 101, 102.01])]
    tags = [(s, 'sector', 'hc') for s in 'ABC']
    tables = {
        'members': {'core': [(s, s, None, 'USD') for s in 'ABC']},
        'closes': {'core': core, 'benchmarks': bench},
        'tags': {'core': tags},
        'calls': [],
    }
    mc.clear_cache()
    yield _StubConn(tables)
    mc.clear_cache()


def test_load_comparison_data_and_cache(stub):
    data = mc.load_comparison_data(stub)
    assert list(data.prices.columns) == ['A', 'B', 'C']
    assert list(data.benchmark_prices.columns) == ['SPY']
    n = len(stub.tables['calls'])
    assert mc.load_comparison_data(stub) is data
    assert len(stub.tables['calls']) == n
    mc.load_comparison_data(stub, use_cache=False)
    assert len(stub.tables['calls']) == 2 * n


def test_benchmark_returns_and_indices(stub):
    data = mc.load_comparison_data(stub)
    br = mc.benchmark_returns(data)
    assert list(br.columns) == ['SPY', 'universe']           # 'hc' has 3 < 5 members
    assert br['universe'].iloc[1] == pytest.approx(np.mean([0.1, 0.0, 0.1]))
    idx = mc.benchmark_indices(data)
    assert idx['SPY'].tolist() == pytest.approx([100.0, 101.0, 102.01])


def test_stock_vs_benchmarks_leaves_stock_out(stub):
    data = mc.load_comparison_data(stub)
    sv = mc.stock_vs_benchmarks(data, 'A')
    assert list(sv.columns) == ['stock', 'SPY', 'universe', 'peers']
    assert sv['universe'].iloc[1] == pytest.approx(0.05)     # B 0.0, C 0.1
    assert sv['peers'].iloc[1] == pytest.approx(0.05)        # universe fallback
    with pytest.raises(KeyError):
        mc.stock_vs_benchmarks(data, 'ZZZ')


def test_sector_etf_map_covers_every_benchmark_sector():
    # every sector ETF is a known benchmark, and each sector has its own ETF
    assert set(mc.SECTOR_ETFS.values()) <= set(mc.BENCHMARK_SYMBOLS)
    assert len(set(mc.SECTOR_ETFS.values())) == len(mc.SECTOR_ETFS) == 11
    assert set(mc.CORE_BENCHMARKS) <= set(mc.BENCHMARK_SYMBOLS)


def test_sector_etf_for():
    tags = pd.DataFrame([('A', 'sector', 'technology'), ('A', 'industry', 'chips'),
                         ('B', 'sector', 'unknown_sector')],
                        columns=['symbol', 'category', 'tag'])
    assert mc.sector_etf_for(tags, 'A') == 'XLK'
    assert mc.sector_etf_for(tags, 'B') is None              # no ETF for the tag
    assert mc.sector_etf_for(tags, 'Z') is None              # untagged
    assert mc.sector_etf_for(pd.DataFrame(), 'A') is None


def test_stock_vs_benchmarks_keeps_core_and_own_sector_etf(stub):
    d = [date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)]
    stub.tables['closes']['benchmarks'] += [
        (sym, dd, p) for sym in ('XLV', 'XLK', 'XLE') for dd, p in zip(d, [50, 51, 52])]
    stub.tables['tags']['core'] = [('A', 'sector', 'technology'),
                                   ('B', 'sector', 'healthcare'),
                                   ('C', 'sector', 'healthcare')]
    data = mc.load_comparison_data(stub)
    # A (technology): SPY + XLV always, plus XLK; never the unrelated XLE
    assert list(mc.stock_vs_benchmarks(data, 'A').columns) == \
        ['stock', 'SPY', 'XLV', 'XLK', 'universe', 'peers']
    # B (healthcare): its sector ETF is XLV, already a core benchmark
    assert list(mc.stock_vs_benchmarks(data, 'B').columns) == \
        ['stock', 'SPY', 'XLV', 'universe', 'peers']
    # benchmark_returns still carries every stored ETF
    assert {'SPY', 'XLV', 'XLK', 'XLE'} <= set(mc.benchmark_returns(data).columns)


def test_cap_method_end_to_end_without_fundamentals(stub):
    data = mc.load_comparison_data(stub)
    # no shares known -> no weights -> NaN, never an exception
    assert mc.benchmark_returns(data, method='cap')['universe'].isna().all()
