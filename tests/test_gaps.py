"""Price gap detection and repair (``price_retrival.gaps``).

DB- and IB-free: hand-built ``stock_days`` / reference frames for detection,
a fake fetcher and recheck for the repair driver.
"""
from types import SimpleNamespace

import pandas as pd
import pytest

from price_retrival import gaps as gp

#: Ten weekdays in Jan 2024; Mon 15 Jan (MLK day) is a holiday, Fri 12 Jan a half-day.
DAYS = pd.bdate_range('2024-01-08', '2024-01-19')
HOLIDAY = pd.Timestamp('2024-01-15')
HALF = pd.Timestamp('2024-01-12')
SYMS = [f'S{k}' for k in range(10)]


def _full():
    """Every stock trades every session: 7 bars, 4 on the half-day."""
    return [(s, d, 4 if d == HALF else 7) for s in SYMS for d in DAYS if d != HOLIDAY]


def _frame(rows):
    return pd.DataFrame(rows, columns=['symbol', 'day', 'bars'])


def _reference(stock_days):
    g = stock_days.groupby('day')
    return pd.DataFrame({'day': list(g.groups), 'stocks': g['symbol'].nunique().values,
                         'expected': g['bars'].agg(lambda s: s.mode().iloc[0]).values})


def _detect(rows, **kw):
    sd = _frame(rows)
    return gp.find_gaps(sd, gp.sessions(_reference(sd)), **kw)


# ------------------------------------------------------------ sessions
def test_sessions_skip_holiday_and_keep_half_day():
    s = gp.sessions(_reference(_frame(_full())))
    assert HOLIDAY not in set(s['day'])
    assert len(s) == len(DAYS) - 1
    assert s.set_index('day').at[HALF, 'expected'] == 4


def test_sessions_follow_a_growing_universe():
    # 2 stocks for 30 days, then 20: the early days are still sessions, and a
    # day with only a stray stock or two among the 20 is not
    early = pd.bdate_range('2023-01-02', periods=30)
    late = pd.bdate_range(early[-1] + pd.Timedelta(days=1), periods=30)
    ref = pd.DataFrame({'day': list(early) + list(late),
                        'stocks': [2] * 30 + [20] * 30, 'expected': 7})
    ref.loc[45, 'stocks'] = 2
    s = set(gp.sessions(ref)['day'])
    assert set(early) <= s and ref.at[45, 'day'] not in s


# ---------------------------------------------------------- find_gaps
def test_clean_data_has_no_gaps_holiday_and_half_day_included():
    assert _detect(_full()).empty


def test_missing_run_merges_across_the_holiday_weekend():
    rows = [r for r in _full()
            if not (r[0] == 'S1' and r[1] in (HALF, pd.Timestamp('2024-01-16')))]
    g = _detect(rows)
    assert len(g) == 1
    w = g.iloc[0]
    # Fri 12th (half-day) and Tue 16th are consecutive sessions: one window
    assert (w['symbol'], w['kind'], w['start'], w['end'], w['sessions'], w['bars_missing']) == \
        ('S1', gp.MISSING, HALF, pd.Timestamp('2024-01-16'), 2, 4 + 7)


def test_partial_day_and_mixed_window():
    rows = [(s, d, 5 if (s == 'S2' and d == pd.Timestamp('2024-01-09')) else b)
            for s, d, b in _full()]
    rows = [r for r in rows if not (r[0] == 'S2' and r[1] == pd.Timestamp('2024-01-10'))]
    g = _detect(rows)
    assert len(g) == 1
    # a partial day next to a missing one is one window, labelled missing
    assert (g.at[0, 'kind'], g.at[0, 'sessions'], g.at[0, 'bars_missing']) == (gp.MISSING, 2, 2 + 7)
    only_partial = [(s, d, 6 if (s == 'S3' and d == pd.Timestamp('2024-01-17')) else b)
                    for s, d, b in _full()]
    g = _detect(only_partial)
    assert (g.at[0, 'kind'], g.at[0, 'bars_missing']) == (gp.PARTIAL, 1)


def test_new_listing_first_day_and_earlier_days_are_not_gaps():
    ipo = pd.Timestamp('2024-01-10')
    rows = [r for r in _full() if r[0] != 'NEW']
    rows += [('NEW', d, 3 if d == ipo else (4 if d == HALF else 7))
             for d in DAYS if d >= ipo and d != HOLIDAY]
    assert _detect(rows).empty


def test_stale_tail_reported_and_optional():
    rows = [r for r in _full() if not (r[0] == 'S4' and r[1] >= pd.Timestamp('2024-01-18'))]
    g = _detect(rows)
    assert (g.at[0, 'kind'], g.at[0, 'start'], g.at[0, 'end'], g.at[0, 'sessions']) == \
        (gp.STALE, pd.Timestamp('2024-01-18'), pd.Timestamp('2024-01-19'), 2)
    assert _detect(rows, include_stale=False).empty


def test_summarise_counts_per_kind_and_zero_rows():
    rows = [r for r in _full() if not (r[0] == 'S1' and r[1] == pd.Timestamp('2024-01-09'))]
    rows = [r for r in rows if not (r[0] == 'S4' and r[1] == pd.Timestamp('2024-01-19'))]
    s = gp.summarise(_detect(rows), SYMS).set_index('symbol')
    assert s.loc['S1', ['windows', 'missing_sessions', 'stale_sessions']].tolist() == [1, 1, 0]
    assert s.loc['S4', ['windows', 'stale_sessions', 'bars_missing']].tolist() == [1, 1, 7]
    assert s.loc['S0'].sum() == 0


# ------------------------------------------------------------ repair
def _gaps():
    return pd.DataFrame([
        ('AAA', gp.MISSING, pd.Timestamp('2024-01-09'), pd.Timestamp('2024-01-10'), 2, 14),
        ('BBB', gp.PARTIAL, pd.Timestamp('2024-01-17'), pd.Timestamp('2024-01-17'), 1, 2),
        ('CCC', gp.MISSING, pd.Timestamp('2024-01-11'), pd.Timestamp('2024-01-11'), 1, 7),
        ('DDD', gp.STALE, pd.Timestamp('2024-01-18'), pd.Timestamp('2024-01-19'), 2, 14),
    ], columns=gp.GAP_COLUMNS)


def test_plan_skips_stale_orders_by_size_and_sets_bounds():
    plan = gp.plan_repairs(_gaps())
    assert plan['symbol'].tolist() == ['AAA', 'CCC', 'BBB']
    assert (plan.at[0, 'fetch_start'], plan.at[0, 'fetch_end']) == ('2024-01-09', '2024-01-11')
    assert gp.plan_repairs(_gaps(), max_windows=1)['symbol'].tolist() == ['AAA']


def test_repair_statuses_after_recheck():
    plan = gp.plan_repairs(_gaps())
    calls, sleeps = [], []

    def fetch(sym, start, end):
        calls.append((sym, start, end))
        if sym == 'CCC':
            raise RuntimeError('IB down')
        return SimpleNamespace(status='success', records=14 if sym == 'AAA' else 1, error=None)

    # after: AAA gone, BBB still short by 1 of its 2 bars
    after = pd.DataFrame([('BBB', gp.PARTIAL, pd.Timestamp('2024-01-17'),
                           pd.Timestamp('2024-01-17'), 1, 1)], columns=gp.GAP_COLUMNS)
    res = {r.symbol: r for r in gp.repair(plan, fetch, recheck=lambda: after,
                                          sleep=sleeps.append)}
    assert calls[0] == ('AAA', '2024-01-09', '2024-01-11')
    assert res['AAA'].status == 'filled' and res['AAA'].bars_fetched == 14
    assert res['BBB'].status == 'partly filled'
    assert res['CCC'].status == 'error' and 'IB down' in res['CCC'].note
    assert len(sleeps) == 2                              # between windows only


def test_repair_not_filled_and_fetch_error_result():
    plan = gp.plan_repairs(_gaps()).head(2)              # AAA, CCC

    def fetch(sym, start, end):
        if sym == 'CCC':
            return SimpleNamespace(status='error', records=0, error='no security definition')
        return SimpleNamespace(status='empty', records=0, error='No data returned')

    res = gp.repair(plan, fetch, recheck=lambda: _gaps(), sleep=lambda s: None)
    assert [r.status for r in res] == ['not filled', 'error']
    assert res[1].note == 'no security definition'
    # without a recheck the outcome is just 'fetched'
    res = gp.repair(plan.head(1), fetch, sleep=lambda s: None)
    assert res[0].status == 'fetched'


# --------------------------------------------------------------- CLI
def test_cli_apply_needs_repair():
    from click.testing import CliRunner
    import main
    res = CliRunner().invoke(main.cli, ['check', 'gaps', '--apply'])
    assert res.exit_code != 0 and '--apply only makes sense with --repair' in res.output
