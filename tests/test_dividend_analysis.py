"""Unit tests for ``dividend_analysis`` (the dividend metrics layer).

DB-free: metric functions run on hand-built DataFrames, and the loaders get a
tiny fake connection that answers each query by table name.
"""
from datetime import date
from decimal import Decimal

import pandas as pd
import pytest

import dividend_analysis as da


# ── builders ────────────────────────────────────────────────────────────
def divs(rows, frequency='quarterly', symbol='TEST'):
    """rows: (date-string, amount[, type]) -> dividends frame."""
    out = []
    for r in rows:
        ex, amount = r[0], r[1]
        kind = r[2] if len(r) > 2 else 'regular'
        out.append({'symbol': symbol, 'ex_date': pd.Timestamp(ex),
                    'amount': float(amount), 'dividend_type': kind,
                    'frequency': frequency})
    df = pd.DataFrame(out, columns=['symbol', 'ex_date', 'amount',
                                    'dividend_type', 'frequency'])
    df['ex_date'] = pd.to_datetime(df['ex_date'])
    return df


def quarterly(start_year, end_year, amount_for_year, months=(3, 6, 9, 12), day=15):
    """Quarterly regular payments; ``amount_for_year(y)`` sets each year's amount."""
    return [(f'{y}-{m:02d}-{day}', amount_for_year(y))
            for y in range(start_year, end_year + 1) for m in months]


def closes(start, end, price=100.0, symbol='TEST'):
    days = pd.bdate_range(start, end)
    return pd.DataFrame({'symbol': symbol, 'date': days, 'close': float(price)})


def fundamentals(rows, symbol='TEST'):
    """rows: (period_end, period_type, eps, fcf, shares)."""
    df = pd.DataFrame(
        [{'symbol': symbol, 'period_end': pd.Timestamp(pe), 'period_type': pt,
          'fiscal_year': pd.Timestamp(pe).year, 'eps_diluted': eps,
          'free_cash_flow': fcf, 'shares_outstanding': sh}
         for pe, pt, eps, fcf, sh in rows],
        columns=['symbol', 'period_end', 'period_type', 'fiscal_year',
                 'eps_diluted', 'free_cash_flow', 'shares_outstanding'])
    for col in ('eps_diluted', 'free_cash_flow', 'shares_outstanding'):
        df[col] = df[col].astype(float)
    return df


# ── TTM and forward ─────────────────────────────────────────────────────
def test_ttm_excludes_specials_and_old_payments():
    d = divs([('2025-06-15', 1.0), ('2025-09-15', 1.0), ('2025-10-01', 5.0, 'special'),
              ('2025-12-15', 1.0), ('2026-03-15', 1.0), ('2026-06-15', 1.0)])
    # Window (2025-06-15, 2026-06-15]: the 2025-06-15 payment is exactly 365 days old.
    assert da.ttm_dividend(d, '2026-06-15') == pytest.approx(4.0)


def test_forward_dividend_uses_latest_payment():
    d = divs(quarterly(2024, 2025, lambda y: 0.5 if y == 2024 else 0.6))
    assert da.forward_dividend(d, '2026-01-10') == pytest.approx(2.4)


def test_forward_dividend_none_without_frequency_or_when_stopped():
    assert da.forward_dividend(divs([('2025-06-01', 1.0)], frequency=None), '2025-07-01') is None
    d = divs(quarterly(2020, 2021, lambda y: 1.0))
    assert da.is_stale(d, '2023-01-01')
    assert da.forward_dividend(d, '2023-01-01') is None


def test_variable_payer_forward_falls_back_to_ttm():
    # Skipped payments: only 2 in the last year for a "quarterly" payer.
    d = divs([('2024-03-15', 1.0), ('2024-06-15', 1.0), ('2024-09-15', 1.0),
              ('2025-05-15', 1.0), ('2025-09-15', 1.4)])
    assert da.is_variable(d, '2025-10-01')
    assert da.forward_dividend(d, '2025-10-01') == pytest.approx(2.4)


def test_two_way_swings_are_variable_but_a_big_raise_is_not():
    swings = divs([('2024-03-15', 1.0), ('2024-06-15', 3.0), ('2024-09-15', 1.0),
                   ('2024-12-15', 3.0), ('2025-03-15', 1.0)])
    assert da.is_variable(swings, '2025-04-01')
    raise_ = divs([('2024-06-15', 0.01), ('2024-09-15', 0.01), ('2024-12-15', 0.01),
                   ('2025-03-15', 0.25), ('2025-06-15', 0.25)])
    assert not da.is_variable(raise_, '2025-07-01')
    assert da.forward_dividend(raise_, '2025-07-01') == pytest.approx(1.0)


# ── growth and streaks ──────────────────────────────────────────────────
def test_annual_totals_drop_first_and_current_year():
    d = divs([('2016-11-20', 0.5)] + quarterly(2017, 2026, lambda y: 0.5))
    totals = da.annual_totals(d, '2026-11-01')
    assert list(totals.index) == list(range(2017, 2026))
    assert totals.loc[2017] == pytest.approx(2.0)


def test_run_rate_ignores_december_payment_slipping_into_january():
    rows = quarterly(2018, 2020, lambda y: 1.0)
    rows.remove(('2020-12-15', 1.0))
    rows.append(('2021-01-04', 1.0))          # Q4 2020 paid late
    rows += [('2021-03-15', 1.0), ('2021-06-15', 1.0), ('2021-09-15', 1.0),
             ('2021-12-15', 1.0)]
    d = divs(rows)
    totals = da.annual_totals(d, '2022-06-01')
    assert totals.loc[2020] == pytest.approx(3.0)       # calendar total dips…
    assert totals.loc[2021] == pytest.approx(5.0)       # …then jumps
    rates = da.year_end_run_rates(d, '2022-06-01')
    assert rates.loc[2021] == pytest.approx(4.0)
    assert da.streaks(rates.loc[2019:2021])[0] >= 1


def test_cagr_and_max_years():
    rates = pd.Series({2019: 1.0, 2020: 1.1, 2021: 1.21, 2022: 1.331, 2023: 1.4641, 2024: 1.61051})
    assert da.dividend_cagr(rates, 5) == pytest.approx(0.10)
    assert da.dividend_cagr(rates, 3) == pytest.approx(0.10)
    assert da.dividend_cagr(rates, 10) is None           # start year not in data
    assert da.dividend_cagr(rates, None) == pytest.approx(0.10)
    assert da.cagr_max_years(rates) == 5
    assert da.dividend_cagr(pd.Series({2020: 0.0, 2021: 1.0}), 1) is None


def test_streaks_growth_then_flat_then_cut():
    rates = pd.Series({2018: 2.0, 2019: 1.5, 2020: 1.5, 2021: 1.6, 2022: 1.6, 2023: 1.7})
    # newest back: 22->23 up, 21->22 flat, 20->21 up, 19->20 flat, 18->19 cut
    assert da.streaks(rates) == (4, 1)
    assert da.streaks(pd.Series({2020: 1.0, 2021: 1.0004})) == (1, 0)  # within noise
    assert da.streaks(pd.Series({2021: 1.0})) == (0, 0)


def test_cut_in_current_year_breaks_streaks():
    rows = quarterly(2018, 2025, lambda y: 1.0 + 0.1 * (y - 2018))
    rows += [('2026-03-15', 0.2), ('2026-06-15', 0.2)]
    d = divs(rows)
    assert da.streaks(da.year_end_run_rates(d, '2026-07-01'))[0] >= 6
    assert da.cut_this_year(d, '2026-07-01')
    m = da.stock_metrics('TEST', d, closes('2025-01-01', '2026-07-01'),
                         fundamentals([]), '2026-07-01')
    assert (m['no_cut_streak'], m['growth_streak']) == (0, 0)


# ── yield history ───────────────────────────────────────────────────────
def test_yield_history_and_range():
    d = divs(quarterly(2019, 2025, lambda y: 1.0))
    c = closes('2020-01-01', '2025-12-31', price=100.0)
    hist = da.yield_history(d, c)
    assert hist.loc['2020-06-01'] == pytest.approx(0.04)  # includes 2019 payments
    c.loc[c['date'] >= '2025-06-01', 'close'] = 50.0
    hist = da.yield_history(d, c)
    assert hist.iloc[-1] == pytest.approx(0.08)
    r = da.yield_range(hist, '2025-12-31')
    assert r['yield_max'] == pytest.approx(0.08)
    assert r['yield_percentile'] == pytest.approx(1.0)
    assert r['yield_range_years'] == pytest.approx(5.0, abs=0.1)


def test_yield_range_empty():
    r = da.yield_range(pd.Series(dtype=float), '2025-01-01')
    assert r['yield_percentile'] is None and r['yield_range_years'] == 0.0


# ── next ex-date ────────────────────────────────────────────────────────
def test_next_ex_date_steps_past_as_of():
    d = divs([('2025-01-01', 1.0), ('2025-04-01', 1.0), ('2025-07-01', 1.0)])
    # Gaps 90 and 91 days -> median 90.5 -> 90 days after 2025-07-01.
    assert da.next_ex_date_estimate(d, '2025-07-15') == date(2025, 9, 29)
    # A stale as-of (prices lag): estimate still lands after as_of.
    assert da.next_ex_date_estimate(d, '2025-10-05') > date(2025, 10, 5)


def test_next_ex_date_none_for_single_or_stopped():
    assert da.next_ex_date_estimate(divs([('2025-01-01', 1.0)], frequency=None), '2025-02-01') is None
    d = divs(quarterly(2020, 2021, lambda y: 1.0))
    assert da.next_ex_date_estimate(d, '2024-01-01') is None


# ── payout and FCF cover ────────────────────────────────────────────────
def test_ttm_eps_sums_four_quarters():
    f = fundamentals([('2025-03-31', 'Q1', 1.0, None, 100), ('2025-06-30', 'Q2', 1.0, None, 100),
                      ('2025-09-30', 'Q3', 1.0, None, 100), ('2025-12-31', 'Q4', 1.5, None, 100),
                      ('2025-12-31', 'FY', 9.9, 500.0, 100)])
    assert da.ttm_eps(f, '2026-02-01') == pytest.approx(4.5)


def test_ttm_eps_falls_back_to_fy_and_ignores_old_data():
    f = fundamentals([('2025-09-30', 'Q3', 1.0, None, 100), ('2025-12-31', 'FY', 4.0, 500.0, 100)])
    assert da.ttm_eps(f, '2026-02-01') == pytest.approx(4.0)
    assert da.ttm_eps(f, '2028-01-01') is None


def test_payout_ratio_needs_positive_eps():
    assert da.payout_ratio(2.0, 4.0) == pytest.approx(0.5)
    assert da.payout_ratio(2.0, -1.0) is None
    assert da.payout_ratio(2.0, None) is None


def test_fcf_coverage():
    d = divs(quarterly(2025, 2025, lambda y: 1.0))
    f = fundamentals([('2025-12-31', 'FY', 5.0, 400.0, 50)])
    # 4.0 per share × 50 shares = 200 paid; FCF 400 -> 2x cover.
    assert da.fcf_coverage(d, f, '2026-02-01') == pytest.approx(2.0)
    assert da.fcf_coverage(d, fundamentals([]), '2026-02-01') is None


# ── combined metrics ────────────────────────────────────────────────────
def _data():
    ko = divs(quarterly(2017, 2026, lambda y: {2025: 0.51, 2026: 0.53}.get(y, 0.40),
                        months=(3, 6, 9, 12))[:-1], symbol='KO')    # no Dec 2026 yet
    sp = divs([('2024-05-01', 3.0, 'special')] + quarterly(2023, 2026, lambda y: 0.25)[:-1],
              symbol='SP')
    data = da.DividendData(
        list_name='test',
        members=pd.DataFrame({'symbol': ['KO', 'NOPAY', 'SP'], 'name': ['Coke', 'None', 'Spec'],
                              'country': [None] * 3, 'currency': ['USD'] * 3}),
        dividends=pd.concat([ko, sp], ignore_index=True),
        closes=pd.concat([closes('2020-01-01', '2026-11-12', 100.0, 'KO'),
                          closes('2020-01-01', '2026-11-12', 50.0, 'NOPAY'),
                          closes('2020-01-01', '2026-11-12', 20.0, 'SP')], ignore_index=True),
        fundamentals=fundamentals([('2025-12-31', 'FY', 2.5, 1e10, 4.3e9)], symbol='KO'),
    )
    return data


def test_compute_metrics_rows_and_columns():
    data = _data()
    m = da.compute_metrics(data)
    assert list(m.columns) == da.METRIC_COLUMNS
    assert list(m['symbol']) == ['KO', 'SP']                      # non-payer dropped
    assert len(da.compute_metrics(data, include_non_payers=True)) == 3
    ko = m.set_index('symbol').loc['KO']
    assert ko['last_close_date'] == date(2026, 11, 12)           # default as_of
    assert ko['forward_yield'] == pytest.approx(0.53 * 4 / 100)
    assert ko['ttm_dividend'] == pytest.approx(0.51 + 3 * 0.53)
    assert ko['payout_ratio'] == pytest.approx(ko['ttm_dividend'] / 2.5)
    assert ko['no_cut_streak'] >= 1
    sp = m.set_index('symbol').loc['SP']
    assert sp['specials_5y'] == 1
    assert sp['ttm_dividend'] == pytest.approx(1.0)               # 4 × 0.25, special excluded
    assert pd.isna(sp['payout_ratio'])                           # no fundamentals


def test_stopped_payer_has_no_forward_or_percentile():
    d = divs(quarterly(2017, 2020, lambda y: 0.1))
    m = da.stock_metrics('OLD', d, closes('2020-01-01', '2026-11-12'), fundamentals([]),
                         '2026-11-12')
    assert m['stopped'] and m['forward_yield'] is None
    assert m['yield_percentile'] is None and m['next_ex_date_est'] is None


# ── loaders (fake connection) ───────────────────────────────────────────
class _Cursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        self.conn.calls += 1
        for key, rows in self.conn.answers.items():
            if key in sql:
                self.rows = rows
                return
        raise AssertionError(f'unexpected SQL: {sql}')

    def fetchall(self):
        return self.rows


class _Conn:
    def __init__(self):
        self.calls = 0
        self.answers = {
            'FROM watchlist_members wm\nJOIN stocks': [('KO', 'Coca-Cola', None, 'USD')],
            'FROM dividends': [('KO', date(2025, 12, 1), Decimal('0.5100'), 'regular', 'quarterly')],
            'FROM price_bars': [('KO', date(2025, 12, 1), Decimal('70.12'))],
            'FROM fundamentals': [('KO', date(2025, 12, 31), 'FY', 2025, Decimal('2.4700'),
                                   None, 4300000000)],
        }

    def cursor(self):
        return _Cursor(self)


def test_loaders_convert_types_and_cache():
    da.clear_cache()
    conn = _Conn()
    data = da.load_watchlist_data(conn, 'test')
    assert conn.calls == 4
    assert data.dividends['amount'].dtype == float
    assert data.dividends['ex_date'].iloc[0] == pd.Timestamp('2025-12-01')
    assert data.closes['close'].iloc[0] == pytest.approx(70.12)
    assert pd.isna(data.fundamentals['free_cash_flow'].iloc[0])
    assert da.load_watchlist_data(conn, 'test') is data and conn.calls == 4
    da.load_watchlist_data(conn, 'test', use_cache=False)
    assert conn.calls == 8
    da.clear_cache()


def test_daily_close_sql_uses_trading_day():
    sql = da._DAILY_CLOSES_SQL
    assert "AT TIME ZONE 'America/New_York'" in sql and "WHEN 'CASH'" in sql
    assert "AT TIME ZONE 'America/Chicago'" in sql                  # futures roll
    assert "bar_size = '1 hour'" in sql
