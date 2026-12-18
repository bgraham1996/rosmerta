"""Sector moves model (``price_models/sector_moves.py``).

DB-free: a synthetic ``ComparisonData`` with constant daily growth per stock,
so every period return has a closed form.
"""
import numpy as np
import pandas as pd
import pytest

from price_models import market_comparison as mc
from price_models import sector_moves as sm

DAYS = pd.bdate_range('2024-01-01', '2025-06-30')
#: symbol -> (sector tag or None, daily growth)
STOCKS = {
    'T1': ('technology', 0.002),
    'T2': ('technology', 0.000),
    'T3': ('technology', -0.001),
    'H1': ('healthcare', 0.001),
    'H2': ('healthcare', 0.001),
    'H3': ('healthcare', -0.002),
    'E1': ('energy', 0.003),
    'U1': (None, 0.0005),
}


def _closes(symbol_growth, days=DAYS, base=100.0):
    rows = []
    for sym, g in symbol_growth.items():
        prices = base * (1.0 + g) ** np.arange(len(days))
        rows += [(sym, d, p) for d, p in zip(days, prices)]
    return pd.DataFrame(rows, columns=['symbol', 'date', 'close'])


@pytest.fixture
def data():
    tags = [(s, 'sector', sec) for s, (sec, _) in STOCKS.items() if sec]
    tags.append(('T1', 'industry', 'software'))
    bench = _closes({'XLK': 0.001, 'SPY': 0.0005})
    return mc.ComparisonData(
        list_name='core',
        members=pd.DataFrame({'symbol': list(STOCKS), 'name': [f'{s} Inc' for s in STOCKS],
                              'country': None, 'currency': 'USD'}),
        closes=_closes({s: g for s, (_, g) in STOCKS.items()}),
        benchmark_closes=bench,
        tags=pd.DataFrame(tags, columns=['symbol', 'category', 'tag']),
        fundamentals=pd.DataFrame(),
    )


def _growth(g, n):
    return (1.0 + g) ** n - 1.0


AS_OF = DAYS[-1]


# ------------------------------------------------------------------ periods
def test_period_start():
    idx = DAYS
    assert sm.period_start('1d', AS_OF, idx) == DAYS[-2]
    assert sm.period_start('ytd', '2025-06-30') == pd.Timestamp('2024-12-31')
    assert sm.period_start('1m', '2025-06-30') == pd.Timestamp('2025-05-30')
    with pytest.raises(ValueError):
        sm.period_start('2w', AS_OF)
    with pytest.raises(ValueError):
        sm.period_start('1d', AS_OF)                     # needs the index


def test_stock_sectors_first_tag_and_untagged():
    tags = pd.DataFrame([('A', 'sector', 'utilities'), ('A', 'sector', 'energy'),
                         ('A', 'industry', 'zzz')], columns=['symbol', 'category', 'tag'])
    s = sm.stock_sectors(tags, ['A', 'B'])
    assert s.to_dict() == {'A': 'energy', 'B': sm.UNTAGGED}
    assert sm.stock_sectors(pd.DataFrame(), ['A']).tolist() == [sm.UNTAGGED]


def test_period_returns_match_closed_form(data):
    r = sm.period_returns(data.returns, '1d', AS_OF)
    assert r['T1'] == pytest.approx(0.002)
    n_ytd = int(((DAYS > '2024-12-31') & (DAYS <= AS_OF)).sum())
    r = sm.period_returns(data.returns, 'ytd', AS_OF)
    assert r['E1'] == pytest.approx(_growth(0.003, n_ytd))


def test_short_history_gives_nan(data):
    late = _closes({'NEW': 0.01}, days=pd.bdate_range('2025-06-01', AS_OF))
    data.closes = pd.concat([data.closes, late], ignore_index=True)
    data._cache.clear()
    r = sm.period_returns(data.returns, '3m', AS_OF)
    assert np.isnan(r['NEW'])
    assert not np.isnan(r['T1'])


# ------------------------------------------------------------- sector table
def test_equal_weight_contributions_sum_to_universe(data):
    t = sm.sector_table(data, '1m', 'equal', AS_OF)
    assert list(t.columns) == sm.SECTOR_COLUMNS
    assert t['contribution'].sum() == pytest.approx(t.attrs['universe_return'])
    assert t['weight'].sum() == pytest.approx(1.0)
    moves = sm.member_moves(data, '1m', 'equal', AS_OF)
    assert t.attrs['universe_return'] == pytest.approx(moves['return'].mean())
    tech = t.set_index('sector').loc['technology']
    assert tech['weight'] == pytest.approx(3 / 8)
    assert tech['return'] == pytest.approx(
        moves.loc[moves['sector'] == 'technology', 'return'].mean())
    assert tech['best'] == 'T1' and tech['worst'] == 'T3'
    assert tech['breadth'] == pytest.approx(1 / 3)       # T2 flat isn't up


def test_small_sectors_flagged_not_hidden(data):
    t = sm.sector_table(data, '1m', 'equal', AS_OF).set_index('sector')
    assert set(t.index) == {'technology', 'healthcare', 'energy', sm.UNTAGGED}
    assert bool(t.loc['energy', 'small']) and bool(t.loc[sm.UNTAGGED, 'small'])
    assert not bool(t.loc['technology', 'small'])


def test_sorted_by_contribution(data):
    t = sm.sector_table(data, '3m', 'equal', AS_OF)
    assert t['contribution'].is_monotonic_decreasing


def test_etf_return_and_gap(data):
    t = sm.sector_table(data, '1m', 'equal', AS_OF).set_index('sector')
    start = sm.period_start('1m', AS_OF)
    n = int(((DAYS > start) & (DAYS <= AS_OF)).sum())
    assert t.loc['technology', 'etf'] == 'XLK'
    assert t.loc['technology', 'etf_return'] == pytest.approx(_growth(0.001, n))
    assert t.loc['technology', 'vs_etf'] == pytest.approx(
        t.loc['technology', 'return'] - t.loc['technology', 'etf_return'])
    assert np.isnan(t.loc['healthcare', 'etf_return'])  # XLV not stored here
    assert pd.isna(t.loc[sm.UNTAGGED, 'etf'])


def test_cap_weights_fixed_at_start(data):
    caps = data.prices.copy()
    caps.loc[:, :] = 1.0
    caps['T1'] = 5.0                                     # T1 is 5/12 of the book
    caps['U1'] = np.nan                                  # unknown cap: left out
    data._cache['caps'] = caps
    t = sm.sector_table(data, '1m', 'cap', AS_OF).set_index('sector')
    moves = sm.member_moves(data, '1m', 'cap', AS_OF).set_index('symbol')
    assert moves.loc['T1', 'weight'] == pytest.approx(5 / 11)
    assert np.isnan(moves.loc['U1', 'weight'])
    assert t['contribution'].sum() == pytest.approx(
        (moves['weight'] * moves['return']).sum())
    assert t.loc['technology', 'weight'] == pytest.approx(7 / 11)
    assert np.isnan(t.loc[sm.UNTAGGED, 'return'])      # its only member has no cap
    assert t.loc['technology', 'n_weighted'] == 3
    assert t.loc[sm.UNTAGGED, 'n_weighted'] == 0


def test_median_has_no_contributions(data):
    t = sm.sector_table(data, '1m', 'median', AS_OF).set_index('sector')
    assert t['contribution'].isna().all() and t['weight'].isna().all()
    moves = sm.member_moves(data, '1m', 'equal', AS_OF)
    hc = moves.loc[moves['sector'] == 'healthcare', 'return']
    assert t.loc['healthcare', 'return'] == pytest.approx(hc.median())


def test_bad_method_raises(data):
    with pytest.raises(ValueError):
        sm.sector_table(data, '1m', 'weird', AS_OF)


# ----------------------------------------------------------- matrix and lines
def test_period_matrix_has_universe_row(data):
    m = sm.sector_period_matrix(data, 'equal', AS_OF)
    assert list(m.columns) == list(sm.PERIODS)
    assert 'universe' in m.index
    assert m.loc['technology', '1m'] == pytest.approx(
        sm.sector_table(data, '1m', 'equal', AS_OF).set_index('sector').loc['technology', 'return'])


def test_index_lines_ours_and_etfs(data):
    start = pd.Timestamp('2025-01-02')
    ours = sm.sector_index_lines(data, 'equal', start=start)
    assert set(ours.columns) == {'technology', 'healthcare', 'energy', sm.UNTAGGED, 'universe'}
    assert ours.iloc[0].tolist() == pytest.approx([100.0] * ours.shape[1])
    assert ours['energy'].iloc[-1] == pytest.approx(100.0 * 1.003 ** (len(ours) - 1))
    etfs = sm.sector_index_lines(data, start=start, etfs=True)
    assert set(etfs.columns) == {'technology', 'market'}  # XLK -> technology, SPY -> market


def test_member_moves_drilldown(data):
    m = sm.member_moves(data, '1w', 'equal', AS_OF)
    assert list(m.columns) == sm.MEMBER_COLUMNS
    assert m.loc[m['symbol'] == 'T1', 'name'].item() == 'T1 Inc'
    assert m['contribution'].sum() == pytest.approx(
        sm.sector_table(data, '1w', 'equal', AS_OF).attrs['universe_return'])
