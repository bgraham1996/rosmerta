"""Dividend analysis over data already stored in PostgreSQL.

Read-only, like ``data_models``: it loads dividends, daily closes and
fundamentals that the ``price_retrival`` fetchers have persisted, and computes
per-stock dividend metrics. It never writes to the DB.

Two layers:

- **Loaders** (``load_*``, ``load_watchlist_data``) run one query per table for
  a whole watchlist, so the dashboard does not build an ``Asset`` per ticker.
  Daily closes are reduced from hourly bars in SQL.
- **Pure metric functions** work on plain DataFrames and take an explicit
  ``as_of`` date, so they are deterministic and unit-tested without a DB.
  ``compute_metrics`` combines them into one row per dividend payer.

Data facts that shape the maths (prod, 2026-12):

- Dividends are ``source='ib_adjusted'``: ex-dates and per-share amounts only,
  no pay/declaration/record dates, amounts in today's share terms. Next
  ex-dates are therefore estimates.
- Only ``dividend_type == 'regular'`` rows count towards yield and growth.
  Specials are reported separately.
- Growth and streaks use a **year-end run rate** (the sum of the last
  ``payments_per_year`` regular payments up to 31 Dec), not calendar-year
  totals: a quarterly payment slipping from late December into January would
  otherwise read as a cut one year and a jump the next.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Optional

import numpy as np
import pandas as pd

from utils.bars import session_day_sql

#: Payments per year for each stored ``dividends.frequency`` label.
PAYMENTS_PER_YEAR = {
    'monthly': 12,
    'quarterly': 4,
    'semi-annual': 2,
    'annual': 1,
}

#: Days in the trailing window for TTM figures.
TTM_DAYS = 365
#: A payer whose last regular payment is older than this many expected gaps
#: is treated as having stopped (no forward dividend, no next ex-date).
STALE_GAPS = 2.0
#: Relative tolerance when comparing run rates (derived amounts carry noise).
RUN_RATE_TOL = 1e-3
#: The last ``payments_per_year`` payments must fall within this many days of
#: the year end to count as that year's run rate.
RUN_RATE_SPAN_DAYS = 450
#: Recent regular amounts spanning more than this ratio mark a variable payer.
VARIABLE_RATIO = 2.0
#: Look-back for the yield range / percentile.
YIELD_RANGE_YEARS = 5


# ============================================================
# Loaders
# ============================================================
_MEMBERS_SQL = """
SELECT s.symbol, s.name, s.country, s.currency
FROM watchlist_members wm
JOIN stocks s ON s.stock_id = wm.stock_id
WHERE wm.list_name = %s
ORDER BY s.symbol
"""

_DIVIDENDS_SQL = """
SELECT s.symbol, d.ex_date, d.amount, d.dividend_type, d.frequency
FROM dividends d
JOIN watchlist_members wm ON wm.stock_id = d.stock_id AND wm.list_name = %s
JOIN stocks s ON s.stock_id = d.stock_id
ORDER BY s.symbol, d.ex_date
"""

# Last hourly close per stock per *trading day* (``utils.bars.session_day_sql``:
# New York date for equities, 17:00 New York roll for FX, 17:00 Chicago for
# futures; design cross-currency.md D7). Every branch names its zone with
# ``AT TIME ZONE``, because a bare ``timestamp::date`` uses the DB session's zone.
# For regular-hours equities this is the same day as the UTC date.
_DAY = session_day_sql('pb.timestamp', 's.sec_type')
_DAILY_CLOSES_SQL = f"""
SELECT DISTINCT ON (pb.stock_id, {_DAY})
       s.symbol,
       {_DAY} AS day,
       pb.close
FROM price_bars pb
JOIN watchlist_members wm ON wm.stock_id = pb.stock_id AND wm.list_name = %s
JOIN stocks s ON s.stock_id = pb.stock_id
WHERE pb.bar_size = '1 hour'
ORDER BY pb.stock_id, {_DAY}, pb.timestamp DESC
"""

_FUNDAMENTALS_SQL = """
SELECT s.symbol, f.period_end, f.period_type, f.fiscal_year,
       f.eps_diluted, f.free_cash_flow, f.shares_outstanding
FROM fundamentals f
JOIN watchlist_members wm ON wm.stock_id = f.stock_id AND wm.list_name = %s
JOIN stocks s ON s.stock_id = f.stock_id
ORDER BY s.symbol, f.period_end
"""


def _query(conn, sql, params, columns):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=columns)


def _to_float(series: pd.Series) -> pd.Series:
    """NUMERIC columns arrive as ``Decimal``/``None``; make them float/NaN."""
    return pd.to_numeric(series.astype(object), errors='coerce').astype(float)


def load_members(conn, list_name: str) -> pd.DataFrame:
    """Watchlist members: ``symbol, name, country, currency``."""
    return _query(conn, _MEMBERS_SQL, (list_name,),
                  ['symbol', 'name', 'country', 'currency'])


def load_dividends(conn, list_name: str) -> pd.DataFrame:
    """All dividend rows for a watchlist, ordered by symbol and ex-date."""
    df = _query(conn, _DIVIDENDS_SQL, (list_name,),
                ['symbol', 'ex_date', 'amount', 'dividend_type', 'frequency'])
    df['ex_date'] = pd.to_datetime(df['ex_date'])
    df['amount'] = _to_float(df['amount'])
    return df


def load_daily_closes(conn, list_name: str) -> pd.DataFrame:
    """Daily closes (last hourly bar per UTC day): ``symbol, date, close``."""
    df = _query(conn, _DAILY_CLOSES_SQL, (list_name,), ['symbol', 'date', 'close'])
    df['date'] = pd.to_datetime(df['date'])
    df['close'] = _to_float(df['close'])
    return df


def load_fundamentals(conn, list_name: str) -> pd.DataFrame:
    """Fundamentals needed for payout ratio and FCF coverage."""
    df = _query(conn, _FUNDAMENTALS_SQL, (list_name,),
                ['symbol', 'period_end', 'period_type', 'fiscal_year',
                 'eps_diluted', 'free_cash_flow', 'shares_outstanding'])
    df['period_end'] = pd.to_datetime(df['period_end'])
    for col in ('eps_diluted', 'free_cash_flow', 'shares_outstanding'):
        df[col] = _to_float(df[col])
    return df


@dataclass
class DividendData:
    """Everything the dividend view needs for one watchlist."""
    list_name: str
    members: pd.DataFrame
    dividends: pd.DataFrame
    closes: pd.DataFrame
    fundamentals: pd.DataFrame


#: (list_name) -> (loaded_at, DividendData)
_CACHE: dict[str, tuple[float, DividendData]] = {}
#: Seconds a cached load stays valid. Prod data changes at most a few times a
#: day (manual refreshes), so a short TTL keeps tab switches instant.
CACHE_TTL_SECONDS = 15 * 60


def load_watchlist_data(conn, list_name: str, use_cache: bool = True) -> DividendData:
    """Load members, dividends, daily closes and fundamentals for a watchlist.

    Cached in-process for ``CACHE_TTL_SECONDS`` per watchlist; pass
    ``use_cache=False`` (or call ``clear_cache``) after a data refresh.
    """
    now = time.monotonic()
    if use_cache and list_name in _CACHE:
        loaded_at, data = _CACHE[list_name]
        if now - loaded_at < CACHE_TTL_SECONDS:
            return data
    data = DividendData(
        list_name=list_name,
        members=load_members(conn, list_name),
        dividends=load_dividends(conn, list_name),
        closes=load_daily_closes(conn, list_name),
        fundamentals=load_fundamentals(conn, list_name),
    )
    _CACHE[list_name] = (now, data)
    return data


def clear_cache() -> None:
    """Drop every cached watchlist and single-stock load."""
    _CACHE.clear()


# Single-stock variants: same columns as the watchlist queries, filtered by
# symbol instead of watchlist membership (a typed ticker needn't be in the
# selected watchlist).
_STOCK_MEMBERS_SQL = """
SELECT s.symbol, s.name, s.country, s.currency
FROM stocks s WHERE s.symbol = %s
"""

_STOCK_DIVIDENDS_SQL = """
SELECT s.symbol, d.ex_date, d.amount, d.dividend_type, d.frequency
FROM dividends d JOIN stocks s ON s.stock_id = d.stock_id
WHERE s.symbol = %s
ORDER BY d.ex_date
"""

_STOCK_DAILY_CLOSES_SQL = f"""
SELECT DISTINCT ON ({_DAY})
       s.symbol,
       {_DAY} AS day,
       pb.close
FROM price_bars pb JOIN stocks s ON s.stock_id = pb.stock_id
WHERE s.symbol = %s AND pb.bar_size = '1 hour'
ORDER BY {_DAY}, pb.timestamp DESC
"""

_STOCK_FUNDAMENTALS_SQL = """
SELECT s.symbol, f.period_end, f.period_type, f.fiscal_year,
       f.eps_diluted, f.free_cash_flow, f.shares_outstanding
FROM fundamentals f JOIN stocks s ON s.stock_id = f.stock_id
WHERE s.symbol = %s
ORDER BY f.period_end
"""


def load_stock_data(conn, symbol: str, use_cache: bool = True) -> DividendData:
    """``DividendData`` for one stock (``list_name`` is the symbol).

    Shares the in-process cache with ``load_watchlist_data`` under the key
    ``'stock:<symbol>'``. ``members`` is empty when the symbol is unknown.
    """
    key = f"stock:{symbol}"
    now = time.monotonic()
    if use_cache and key in _CACHE:
        loaded_at, data = _CACHE[key]
        if now - loaded_at < CACHE_TTL_SECONDS:
            return data
    members = _query(conn, _STOCK_MEMBERS_SQL, (symbol,),
                     ['symbol', 'name', 'country', 'currency'])
    divs = _query(conn, _STOCK_DIVIDENDS_SQL, (symbol,),
                  ['symbol', 'ex_date', 'amount', 'dividend_type', 'frequency'])
    divs['ex_date'] = pd.to_datetime(divs['ex_date'])
    divs['amount'] = _to_float(divs['amount'])
    closes = _query(conn, _STOCK_DAILY_CLOSES_SQL, (symbol,), ['symbol', 'date', 'close'])
    closes['date'] = pd.to_datetime(closes['date'])
    closes['close'] = _to_float(closes['close'])
    fund = _query(conn, _STOCK_FUNDAMENTALS_SQL, (symbol,),
                  ['symbol', 'period_end', 'period_type', 'fiscal_year',
                   'eps_diluted', 'free_cash_flow', 'shares_outstanding'])
    fund['period_end'] = pd.to_datetime(fund['period_end'])
    for col in ('eps_diluted', 'free_cash_flow', 'shares_outstanding'):
        fund[col] = _to_float(fund[col])
    data = DividendData(list_name=symbol, members=members, dividends=divs,
                        closes=closes, fundamentals=fund)
    _CACHE[key] = (now, data)
    return data


# ============================================================
# Pure helpers
# ============================================================
def _ts(value) -> pd.Timestamp:
    return pd.Timestamp(value).normalize()


def regular_dividends(divs: pd.DataFrame) -> pd.DataFrame:
    """Only ``dividend_type == 'regular'`` rows, ordered by ex-date."""
    out = divs[divs['dividend_type'] == 'regular']
    return out.sort_values('ex_date').reset_index(drop=True)


def frequency_of(divs: pd.DataFrame) -> Optional[str]:
    """The stored frequency label (taken from the most recent row)."""
    labels = divs.sort_values('ex_date')['frequency'].dropna()
    return labels.iloc[-1] if len(labels) else None


def payments_per_year(frequency: Optional[str]) -> Optional[int]:
    return PAYMENTS_PER_YEAR.get(frequency) if frequency else None


def _median_gap_days(ex_dates: pd.Series, last_n: int = 8) -> Optional[float]:
    gaps = ex_dates.sort_values().diff().dropna().dt.days.tail(last_n)
    return float(gaps.median()) if len(gaps) else None


def _expected_gap_days(divs: pd.DataFrame) -> Optional[float]:
    """Days between payments: from the frequency, else the median gap."""
    ppy = payments_per_year(frequency_of(divs))
    if ppy:
        return 365.0 / ppy
    return _median_gap_days(regular_dividends(divs)['ex_date'])


def is_stale(divs: pd.DataFrame, as_of) -> bool:
    """True when the last regular payment is overdue by ``STALE_GAPS`` gaps."""
    reg = regular_dividends(divs)
    reg = reg[reg['ex_date'] <= _ts(as_of)]
    if reg.empty:
        return True
    gap = _expected_gap_days(divs)
    if gap is None:  # a single payment: stale after a year and a half
        gap = 365.0
    return (_ts(as_of) - reg['ex_date'].iloc[-1]).days > STALE_GAPS * gap


def last_close(closes: pd.DataFrame, as_of) -> Optional[tuple[pd.Timestamp, float]]:
    """``(date, close)`` of the last close on or before ``as_of``."""
    c = closes[closes['date'] <= _ts(as_of)]
    if c.empty:
        return None
    row = c.sort_values('date').iloc[-1]
    return row['date'], float(row['close'])


# ============================================================
# Yield
# ============================================================
def ttm_dividend(divs: pd.DataFrame, as_of) -> float:
    """Sum of regular dividends with an ex-date in the last 365 days."""
    end = _ts(as_of)
    reg = regular_dividends(divs)
    window = reg[(reg['ex_date'] > end - pd.Timedelta(days=TTM_DAYS))
                 & (reg['ex_date'] <= end)]
    return float(window['amount'].sum())


def is_variable(divs: pd.DataFrame, as_of) -> bool:
    """True when the latest payment is a poor guide to the next year, e.g.
    SQM's profit-linked payouts. Either:

    - the payment count in the last 365 days is off the stored frequency by
      more than one (payments skipped or bunched), or
    - the last two years' amounts move both up and down, with the largest
      more than ``VARIABLE_RATIO`` × the smallest. A one-way step (a big
      raise, or a cut) is not variable.
    """
    ppy = payments_per_year(frequency_of(divs))
    end = _ts(as_of)
    reg = regular_dividends(divs)
    reg = reg[reg['ex_date'] <= end]
    if ppy and not is_stale(divs, as_of):
        ttm_count = (reg['ex_date'] > end - pd.Timedelta(days=TTM_DAYS)).sum()
        if abs(int(ttm_count) - ppy) > 1:
            return True
    recent = reg[reg['ex_date'] > end - pd.DateOffset(years=2)]['amount']
    if len(recent) < 3 or recent.min() <= 0:
        return False
    steps = recent.diff().dropna()
    two_way = (steps > 0).any() and (steps < 0).any()
    return bool(two_way and recent.max() > VARIABLE_RATIO * recent.min())


def forward_dividend(divs: pd.DataFrame, as_of) -> Optional[float]:
    """Latest regular payment × payments per year.

    For a variable payer (``is_variable``) the TTM dividend is used instead.
    ``None`` when the frequency is unknown/irregular or the payer looks to have
    stopped (``is_stale``).
    """
    ppy = payments_per_year(frequency_of(divs))
    if not ppy or is_stale(divs, as_of):
        return None
    if is_variable(divs, as_of):
        return ttm_dividend(divs, as_of)
    reg = regular_dividends(divs)
    reg = reg[reg['ex_date'] <= _ts(as_of)]
    return float(reg['amount'].iloc[-1]) * ppy


def _safe_div(num, den) -> Optional[float]:
    if num is None or den is None or not np.isfinite(den) or den <= 0:
        return None
    return float(num) / float(den)


# ============================================================
# Growth and streaks
# ============================================================
def annual_totals(divs: pd.DataFrame, as_of) -> pd.Series:
    """Regular dividends per calendar year, **complete years only**.

    Drops the current year (not over) and the first year in the data (the
    history starts mid-year, or the stock started paying mid-year). Intended
    for display; growth maths uses ``year_end_run_rates``.
    """
    reg = regular_dividends(divs)
    reg = reg[reg['ex_date'] <= _ts(as_of)]
    if reg.empty:
        return pd.Series(dtype=float)
    totals = reg.groupby(reg['ex_date'].dt.year)['amount'].sum()
    first_year = int(reg['ex_date'].dt.year.min())
    keep = (totals.index > first_year) & (totals.index < _ts(as_of).year)
    return totals[keep].astype(float)


def calendar_totals(divs: pd.DataFrame, as_of) -> pd.DataFrame:
    """Every calendar year's regular and special totals, for charting.

    Columns: ``year, regular, special, payments, partial, growth``.
    ``partial`` marks the first year in the data and the current year;
    ``growth`` is the year-on-year change in the regular total, set only when
    both years are complete.
    """
    cols = ['year', 'regular', 'special', 'payments', 'partial', 'growth']
    d = divs[divs['ex_date'] <= _ts(as_of)]
    if d.empty:
        return pd.DataFrame(columns=cols)
    year = d['ex_date'].dt.year
    is_reg = d['dividend_type'] == 'regular'
    first, current = int(year.min()), _ts(as_of).year
    years = range(first, max(int(year.max()), current) + 1)
    out = pd.DataFrame({
        'year': list(years),
        'regular': [float(d.loc[is_reg & (year == y), 'amount'].sum()) for y in years],
        'special': [float(d.loc[~is_reg & (year == y), 'amount'].sum()) for y in years],
        'payments': [int((is_reg & (year == y)).sum()) for y in years],
    })
    out['partial'] = out['year'].isin([first, current])
    prev = out['regular'].shift(1)
    complete_pair = ~out['partial'] & ~out['partial'].shift(1, fill_value=True)
    out['growth'] = (out['regular'] / prev - 1).where(complete_pair & (prev > 0))
    out['growth'] = out['growth'].astype(object).where(out['growth'].notna(), None)
    return out[cols]


def year_end_run_rates(divs: pd.DataFrame, as_of) -> pd.Series:
    """Annualised regular dividend at each complete year end.

    For a payer with a known frequency, the run rate at 31 Dec of year Y is the
    sum of its last ``payments_per_year`` regular payments up to that date,
    counting only payments within ``RUN_RATE_SPAN_DAYS`` (so a suspension shows
    up as a lower rate). A year end counts only once a full set of payments
    exists before it. Without a frequency, falls back to ``annual_totals``.
    """
    ppy = payments_per_year(frequency_of(divs))
    if not ppy:
        return annual_totals(divs, as_of)
    reg = regular_dividends(divs)
    reg = reg[reg['ex_date'] <= _ts(as_of)]
    if len(reg) < ppy:
        return pd.Series(dtype=float)
    first_full = reg['ex_date'].iloc[ppy - 1].year  # year of the ppy-th payment
    rates = {
        year: _run_rate(reg, ppy, pd.Timestamp(year=year, month=12, day=31))
        for year in range(first_full, _ts(as_of).year)
    }
    return pd.Series(rates, dtype=float)


def _run_rate(reg: pd.DataFrame, ppy: int, at: pd.Timestamp) -> float:
    """Sum of the last ``ppy`` regular payments up to ``at`` that fall within
    ``RUN_RATE_SPAN_DAYS`` of it."""
    upto = reg[reg['ex_date'] <= at].tail(ppy)
    upto = upto[upto['ex_date'] > at - pd.Timedelta(days=RUN_RATE_SPAN_DAYS)]
    return float(upto['amount'].sum())


def current_run_rate(divs: pd.DataFrame, as_of) -> Optional[float]:
    """The run rate at ``as_of`` (same rule as ``year_end_run_rates``);
    ``None`` without a known frequency."""
    ppy = payments_per_year(frequency_of(divs))
    if not ppy:
        return None
    return _run_rate(regular_dividends(divs), ppy, _ts(as_of))


def cut_this_year(divs: pd.DataFrame, as_of) -> bool:
    """True when the current run rate is below the last year-end run rate, so
    a cut made in the current (incomplete) year still breaks the streaks."""
    rates = year_end_run_rates(divs, as_of)
    now = current_run_rate(divs, as_of)
    if now is None or rates.empty:
        return False
    return now < rates.iloc[-1] * (1 - RUN_RATE_TOL)


def dividend_cagr(rates: pd.Series, years: Optional[int] = None) -> Optional[float]:
    """Compound annual growth of the run rate over ``years`` (``None`` = max).

    Measured from the latest year end back ``years`` years; ``None`` when the
    start year is missing or either end is not positive.
    """
    if len(rates) < 2:
        return None
    end_year = int(rates.index.max())
    start_year = int(rates.index.min()) if years is None else end_year - years
    if start_year not in rates.index or start_year == end_year:
        return None
    start, end = rates[start_year], rates[end_year]
    if start <= 0 or end <= 0:
        return None
    return float((end / start) ** (1 / (end_year - start_year)) - 1)


def cagr_max_years(rates: pd.Series) -> int:
    """Number of years spanned by ``dividend_cagr(rates, None)``."""
    return int(rates.index.max() - rates.index.min()) if len(rates) >= 2 else 0


def streaks(rates: pd.Series) -> tuple[int, int]:
    """``(no_cut, growth)`` streaks of consecutive year ends, newest backwards.

    ``no_cut`` counts years whose run rate did not fall; ``growth`` counts
    years whose run rate rose. Both are capped by the data's history.
    """
    values = rates.sort_index().to_list()
    no_cut = growth = 0
    counting_growth = True
    for prev, cur in zip(reversed(values[:-1]), reversed(values[1:])):
        if prev <= 0 or cur < prev * (1 - RUN_RATE_TOL):
            break
        no_cut += 1
        if counting_growth and cur > prev * (1 + RUN_RATE_TOL):
            growth += 1
        else:
            counting_growth = False
    return no_cut, growth


# ============================================================
# Yield history
# ============================================================
def yield_history(divs: pd.DataFrame, closes: pd.DataFrame) -> pd.Series:
    """Daily trailing-12-month yield: TTM regular dividend ÷ close.

    Indexed by close date. The TTM sum includes dividends from before the
    first close, so the series is correct from its first day.
    """
    c = closes.sort_values('date')
    if c.empty:
        return pd.Series(dtype=float)
    reg = regular_dividends(divs)
    ex = reg['ex_date'].to_numpy(dtype='datetime64[ns]')
    cum = np.concatenate([[0.0], np.cumsum(reg['amount'].to_numpy(dtype=float))])
    days = c['date'].to_numpy(dtype='datetime64[ns]')
    lo = np.searchsorted(ex, days - np.timedelta64(TTM_DAYS, 'D'), side='right')
    hi = np.searchsorted(ex, days, side='right')
    ttm = cum[hi] - cum[lo]
    closes_arr = c['close'].to_numpy(dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        y = np.where(closes_arr > 0, ttm / closes_arr, np.nan)
    return pd.Series(y, index=pd.DatetimeIndex(c['date']), name='ttm_yield')


def yield_range(history: pd.Series, as_of, years: int = YIELD_RANGE_YEARS) -> dict:
    """Min / median / max of the yield over the look-back, plus where the
    latest value sits in it (``percentile`` in 0–1, share of days at or
    below it). Empty values are ``None``.
    """
    end = _ts(as_of)
    window = history.dropna()
    if not window.empty:
        window = window[(window.index > end - pd.DateOffset(years=years))
                        & (window.index <= end)]
    if window.empty:
        return {'yield_min': None, 'yield_median': None, 'yield_max': None,
                'yield_percentile': None, 'yield_range_years': 0.0}
    current = window.iloc[-1]
    span_years = (window.index[-1] - window.index[0]).days / 365.25
    return {
        'yield_min': float(window.min()),
        'yield_median': float(window.median()),
        'yield_max': float(window.max()),
        'yield_percentile': float((window <= current).mean()),
        'yield_range_years': round(span_years, 1),
    }


# ============================================================
# Next ex-date
# ============================================================
def next_ex_date_estimate(divs: pd.DataFrame, as_of) -> Optional[date]:
    """Estimated next regular ex-date after ``as_of``: the last ex-date plus
    the median recent gap, stepped forward past ``as_of``. An estimate only —
    the data has no announced dates. ``None`` for a stopped payer or one with
    a single payment.
    """
    reg = regular_dividends(divs)
    reg = reg[reg['ex_date'] <= _ts(as_of)]
    if len(reg) < 2 or is_stale(divs, as_of):
        return None
    gap = _median_gap_days(reg['ex_date'])
    if not gap or gap <= 0:
        return None
    nxt = reg['ex_date'].iloc[-1]
    while nxt <= _ts(as_of):
        nxt = nxt + pd.Timedelta(days=round(gap))
    return nxt.date()


# ============================================================
# Safety: payout ratio and FCF coverage
# ============================================================
_QUARTERS = ('Q1', 'Q2', 'Q3', 'Q4')
#: Latest four quarters must end within this many days of each other.
_TTM_QUARTER_SPAN_DAYS = 300
#: Fundamentals older than this (to ``as_of``) are ignored.
_FUNDAMENTALS_MAX_AGE_DAYS = 550


def ttm_eps(fund: pd.DataFrame, as_of) -> Optional[float]:
    """Trailing diluted EPS: the last four quarters if they are consecutive
    and recent, else the latest recent FY value.
    """
    end = _ts(as_of)
    recent = fund[(fund['period_end'] <= end)
                  & (fund['period_end'] > end - pd.Timedelta(days=_FUNDAMENTALS_MAX_AGE_DAYS))]
    q = (recent[recent['period_type'].isin(_QUARTERS)]
         .dropna(subset=['eps_diluted'])
         .drop_duplicates('period_end', keep='last')
         .sort_values('period_end')
         .tail(4))
    if len(q) == 4 and (q['period_end'].iloc[-1] - q['period_end'].iloc[0]).days <= _TTM_QUARTER_SPAN_DAYS:
        return float(q['eps_diluted'].sum())
    fy = recent[recent['period_type'] == 'FY'].dropna(subset=['eps_diluted'])
    if fy.empty:
        return None
    return float(fy.sort_values('period_end')['eps_diluted'].iloc[-1])


def payout_ratio(ttm_div: float, eps: Optional[float]) -> Optional[float]:
    """TTM dividend ÷ TTM EPS; ``None`` when EPS is missing or not positive.

    Dividends are split-adjusted and EPS is as reported, so this is only valid
    as a *current* value (no split inside the TTM window).
    """
    if eps is None or eps <= 0:
        return None
    return float(ttm_div) / eps


def fcf_coverage(divs: pd.DataFrame, fund: pd.DataFrame, as_of) -> Optional[float]:
    """Latest FY free cash flow ÷ dividends paid that fiscal year.

    Dividends paid ≈ regular dividends per share with ex-dates in the fiscal
    year × ``shares_outstanding``. ``None`` when anything is missing.
    """
    end = _ts(as_of)
    fy = fund[(fund['period_type'] == 'FY') & (fund['period_end'] <= end)
              & (fund['period_end'] > end - pd.Timedelta(days=_FUNDAMENTALS_MAX_AGE_DAYS))]
    fy = fy.dropna(subset=['free_cash_flow', 'shares_outstanding'])
    if fy.empty:
        return None
    row = fy.sort_values('period_end').iloc[-1]
    dps = ttm_dividend(divs, row['period_end'])
    paid = dps * row['shares_outstanding']
    return _safe_div(row['free_cash_flow'], paid)


# ============================================================
# Per-stock and per-watchlist metrics
# ============================================================
#: Columns of ``compute_metrics``'s result, in display order.
METRIC_COLUMNS = [
    'symbol', 'name', 'last_close', 'last_close_date', 'frequency',
    'ttm_dividend', 'ttm_yield', 'forward_dividend', 'forward_yield',
    'cagr_3y', 'cagr_5y', 'cagr_max', 'cagr_max_years',
    'no_cut_streak', 'growth_streak',
    'payout_ratio', 'fcf_coverage',
    'yield_min', 'yield_median', 'yield_max', 'yield_percentile', 'yield_range_years',
    'last_ex_date', 'next_ex_date_est', 'specials_5y', 'payments',
    'stopped', 'variable',
]


def stock_metrics(symbol: str, divs: pd.DataFrame, closes: pd.DataFrame,
                  fund: pd.DataFrame, as_of, name: Optional[str] = None,
                  include_safety: bool = True) -> dict:
    """All dividend metrics for one stock as of ``as_of`` (a flat dict)."""
    as_of = _ts(as_of)
    lc = last_close(closes, as_of)
    close_date, close = lc if lc else (None, None)
    ttm = ttm_dividend(divs, as_of)
    fwd = forward_dividend(divs, as_of)
    rates = year_end_run_rates(divs, as_of)
    no_cut, growth = (0, 0) if cut_this_year(divs, as_of) else streaks(rates)
    reg = regular_dividends(divs)
    reg = reg[reg['ex_date'] <= as_of]
    specials = divs[(divs['dividend_type'] == 'special')
                    & (divs['ex_date'] > as_of - pd.DateOffset(years=5))
                    & (divs['ex_date'] <= as_of)]
    eps = ttm_eps(fund, as_of) if include_safety else None

    row = {
        'symbol': symbol,
        'name': name,
        'last_close': close,
        'last_close_date': close_date.date() if close_date is not None else None,
        'frequency': frequency_of(divs),
        'ttm_dividend': ttm,
        'ttm_yield': _safe_div(ttm, close),
        'forward_dividend': fwd,
        'forward_yield': _safe_div(fwd, close) if fwd is not None else None,
        'cagr_3y': dividend_cagr(rates, 3),
        'cagr_5y': dividend_cagr(rates, 5),
        'cagr_max': dividend_cagr(rates, None),
        'cagr_max_years': cagr_max_years(rates),
        'no_cut_streak': no_cut,
        'growth_streak': growth,
        'payout_ratio': payout_ratio(ttm, eps) if include_safety else None,
        'fcf_coverage': fcf_coverage(divs, fund, as_of) if include_safety else None,
        'last_ex_date': reg['ex_date'].iloc[-1].date() if len(reg) else None,
        'next_ex_date_est': next_ex_date_estimate(divs, as_of),
        'specials_5y': int(len(specials)),
        'payments': int(len(reg)),
        'stopped': is_stale(divs, as_of),
        'variable': is_variable(divs, as_of),
    }
    row.update(yield_range(yield_history(divs, closes), as_of))
    if not ttm:
        # A zero current yield (stopped payer) makes the percentile meaningless.
        row['yield_percentile'] = None
    return row


def default_as_of(data: DividendData) -> Optional[pd.Timestamp]:
    """The latest close date in the data: yields line up with the prices we
    have, even when prod prices are stale."""
    if data.closes.empty:
        return None
    return data.closes['date'].max()


def compute_metrics(data: DividendData, as_of=None,
                    include_non_payers: bool = False) -> pd.DataFrame:
    """One row per watchlist member with dividend metrics (``METRIC_COLUMNS``).

    ``as_of`` defaults to ``default_as_of(data)``. Members with no dividend
    rows are dropped unless ``include_non_payers``. Payout ratio and FCF
    coverage come out blank for most foreign filers (AZN, NVO, SQM…) simply
    because EDGAR holds no US-GAAP fundamentals for them; ``stocks.country``
    is not populated in prod, so it can't be used to filter.
    """
    as_of = _ts(as_of) if as_of is not None else default_as_of(data)
    if as_of is None:
        as_of = _ts(date.today())
    divs_by = dict(tuple(data.dividends.groupby('symbol')))
    closes_by = dict(tuple(data.closes.groupby('symbol')))
    fund_by = dict(tuple(data.fundamentals.groupby('symbol')))
    empty_divs = data.dividends.iloc[0:0]
    empty_closes = data.closes.iloc[0:0]
    empty_fund = data.fundamentals.iloc[0:0]

    rows = []
    for m in data.members.itertuples(index=False):
        divs = divs_by.get(m.symbol, empty_divs)
        if divs.empty and not include_non_payers:
            continue
        rows.append(stock_metrics(
            m.symbol, divs, closes_by.get(m.symbol, empty_closes),
            fund_by.get(m.symbol, empty_fund), as_of, name=m.name,
        ))
    return pd.DataFrame(rows, columns=METRIC_COLUMNS)


# ============================================================
# Ex-date event study
# ============================================================
#: Trading days before / after the ex-date in each event window.
EVENT_BEFORE = 5
EVENT_AFTER = 10
#: Buy this many trading days before the ex-date (at that day's close).
BUY_BEFORE_DAYS = (1, 3, 5)
#: An ex-date whose first close on/after it is further away than this is a
#: gap in the price data, not an event.
_EVENT_MAX_SNAP_DAYS = 4


def market_index(closes: pd.DataFrame) -> pd.Series:
    """Equal-weight index of a set of stocks: the mean daily return across
    symbols (each stock's missing days skipped), compounded from 1.0."""
    if closes.empty:
        return pd.Series(dtype=float)
    wide = closes.pivot_table(index='date', columns='symbol', values='close').sort_index()
    rets = wide.pct_change(fill_method=None).mean(axis=1, skipna=True).fillna(0.0)
    return (1 + rets).cumprod()


def ex_date_events(divs: pd.DataFrame, closes: pd.DataFrame,
                   market: Optional[pd.Series] = None,
                   before: int = EVENT_BEFORE, after: int = EVENT_AFTER,
                   hold: Optional[int] = None) -> pd.DataFrame:
    """One row per regular ex-date with a full window of closes.

    Day 0 is the first close on or after the ex-date; every price is
    measured against the close the day before (``ref_close``, day −1).

    Columns:

    - ``p{k}`` for k in −before..after: return vs ``ref_close`` (market-
      adjusted when ``market`` is given: the market's return over the same
      span is subtracted).
    - ``drop_ratio``: the day-0 fall as a multiple of the dividend
      (1.0 = the price fell by exactly the dividend).
    - ``recovery_days``: trading days until the close is back to
      ``ref_close`` (0 = never fell); ``None`` if not within ``after`` days.
    - ``buy_{k}d`` / ``buy_{k}d_ex_div``: return of buying at the close k
      days before day 0 and selling at the close on day ``hold`` (default
      ``after``), with and without the dividend.
    """
    hold = after if hold is None else min(hold, after)
    cols = (['symbol', 'ex_date', 'amount', 'ref_close', 'yield', 'drop_ratio', 'recovery_days']
            + [f'p{k}' for k in range(-before, after + 1)]
            + [f'buy_{k}d' for k in BUY_BEFORE_DAYS]
            + [f'buy_{k}d_ex_div' for k in BUY_BEFORE_DAYS])
    reg = regular_dividends(divs)
    c = closes.sort_values('date').reset_index(drop=True)
    if reg.empty or c.empty:
        return pd.DataFrame(columns=cols)
    dates = c['date'].to_numpy(dtype='datetime64[ns]')
    px = c['close'].to_numpy(dtype=float)
    mkt = None
    if market is not None and not market.empty:
        mkt = market.reindex(c['date']).ffill().to_numpy(dtype=float)
    symbol = c['symbol'].iloc[0] if 'symbol' in c else None
    buy_back = max(BUY_BEFORE_DAYS)

    def rel(i, j):
        """Return from close i to close j, market-adjusted if available."""
        r = px[j] / px[i] - 1
        if mkt is not None and np.isfinite(mkt[i]) and np.isfinite(mkt[j]) and mkt[i] > 0:
            r -= mkt[j] / mkt[i] - 1
        return float(r)

    rows = []
    for ex, amount in zip(reg['ex_date'], reg['amount']):
        t0 = int(np.searchsorted(dates, np.datetime64(ex, 'ns'), side='left'))
        if t0 >= len(dates):
            continue
        if (pd.Timestamp(dates[t0]) - pd.Timestamp(ex)).days > _EVENT_MAX_SNAP_DAYS:
            continue
        if t0 - max(before, buy_back) < 0 or t0 + after >= len(dates):
            continue
        ref = px[t0 - 1]
        if not (ref > 0 and amount > 0):
            continue
        path = {f'p{k}': (0.0 if k == -1 else rel(t0 - 1, t0 + k))
                for k in range(-before, after + 1)}
        recovery = next((k for k in range(0, after + 1) if path[f'p{k}'] >= 0), None)
        row = {'symbol': symbol, 'ex_date': pd.Timestamp(ex), 'amount': float(amount),
               'ref_close': float(ref), 'yield': float(amount) / ref,
               'drop_ratio': -path['p0'] * ref / float(amount),
               'recovery_days': recovery, **path}
        for k in BUY_BEFORE_DAYS:
            buy, sell = t0 - k, t0 + hold
            price_ret = rel(buy, sell)
            row[f'buy_{k}d_ex_div'] = price_ret
            row[f'buy_{k}d'] = price_ret + float(amount) / px[buy]
        rows.append(row)
    return pd.DataFrame(rows, columns=cols)


def watchlist_events(data: DividendData, adjust_market: bool = False,
                     before: int = EVENT_BEFORE, after: int = EVENT_AFTER,
                     hold: Optional[int] = None,
                     market: Optional[pd.Series] = None) -> pd.DataFrame:
    """``ex_date_events`` for every payer in ``data``, concatenated.

    With ``adjust_market`` each stock's moves have the equal-weight index of
    ``data``'s stocks subtracted (or ``market`` when given, e.g. a
    watchlist's index applied to a single typed stock).
    """
    if adjust_market and market is None:
        market = market_index(data.closes)
    if not adjust_market:
        market = None
    closes_by = dict(tuple(data.closes.groupby('symbol')))
    frames = []
    for symbol, divs in data.dividends.groupby('symbol'):
        if symbol not in closes_by:
            continue
        ev = ex_date_events(divs, closes_by[symbol], market, before, after, hold)
        if not ev.empty:
            frames.append(ev)
    if not frames:
        return ex_date_events(data.dividends.iloc[0:0], data.closes.iloc[0:0],
                              before=before, after=after)
    return pd.concat(frames, ignore_index=True)


def _path_columns(events: pd.DataFrame) -> list[str]:
    return [c for c in events.columns if c.startswith('p') and c[1:].lstrip('-').isdigit()]


def event_path_summary(events: pd.DataFrame) -> pd.DataFrame:
    """Per day offset: mean, median and inter-quartile range of the path.
    Indexed by offset (int); empty when there are no events."""
    pcols = _path_columns(events)
    if events.empty or not pcols:
        return pd.DataFrame(columns=['mean', 'median', 'q25', 'q75'])
    p = events[pcols].astype(float)
    out = pd.DataFrame({
        'mean': p.mean(), 'median': p.median(),
        'q25': p.quantile(0.25), 'q75': p.quantile(0.75),
    })
    out.index = [int(c[1:]) for c in pcols]
    return out


#: Columns of ``event_stock_summary``.
EVENT_SUMMARY_COLUMNS = (
    ['symbol', 'events', 'median_yield', 'median_drop_ratio',
     'median_recovery_days', 'recovered_share']
    + [c for k in BUY_BEFORE_DAYS for c in (f'buy_{k}d_hit_rate', f'buy_{k}d_median')]
)


def event_stock_summary(events: pd.DataFrame) -> pd.DataFrame:
    """Per symbol: event count, median yield and drop ratio, median recovery
    days (of the events that recovered), share recovered within the window,
    and for each buy-before rule the hit rate (return incl. dividend > 0)
    and median return."""
    if events.empty:
        return pd.DataFrame(columns=EVENT_SUMMARY_COLUMNS)
    rows = []
    for symbol, ev in events.groupby('symbol'):
        rec = pd.to_numeric(ev['recovery_days'], errors='coerce')
        row = {
            'symbol': symbol,
            'events': int(len(ev)),
            'median_yield': float(ev['yield'].median()),
            'median_drop_ratio': float(ev['drop_ratio'].median()),
            'median_recovery_days': float(rec.median()) if rec.notna().any() else None,
            'recovered_share': float(rec.notna().mean()),
        }
        for k in BUY_BEFORE_DAYS:
            r = ev[f'buy_{k}d'].astype(float)
            row[f'buy_{k}d_hit_rate'] = float((r > 0).mean())
            row[f'buy_{k}d_median'] = float(r.median())
        rows.append(row)
    return pd.DataFrame(rows, columns=EVENT_SUMMARY_COLUMNS)


# ============================================================
# Income projection
# ============================================================
#: Default amount invested in each ticker (bg, 2026-12-07).
DEFAULT_INVESTMENT = 1000.0
#: Default projection horizon in years.
PROJECTION_YEARS = 10
#: Dividend growth used in projections is clipped to ±this, so one outlier
#: growth rate can't compound into a silly number.
GROWTH_CAP = 0.15

INCOME_COLUMNS = ['symbol', 'amount', 'price', 'shares', 'annual_dps', 'annual_income',
                  'monthly_income', 'yield_on_cost', 'growth', 'growth_source', 'note']


def projection_growth(metrics_row: dict) -> tuple[float, str]:
    """Growth rate for projecting a stock's dividend, and where it came from:
    the 5-year rate, else the longest available, else 0. Clipped to
    ±``GROWTH_CAP``; 0 for a stopped payer."""
    if metrics_row.get('stopped'):
        return 0.0, 'stopped'
    for key, label in (('cagr_5y', '5y'), ('cagr_max', 'max')):
        g = metrics_row.get(key)
        if g is not None and not (isinstance(g, float) and np.isnan(g)):
            clipped = float(min(max(g, -GROWTH_CAP), GROWTH_CAP))
            return clipped, label + (' (capped)' if clipped != g else '')
    return 0.0, 'none'


def income_positions(metrics: pd.DataFrame, amounts: dict[str, float],
                     default_amount: float = DEFAULT_INVESTMENT) -> pd.DataFrame:
    """One row per symbol in ``amounts`` (order kept): shares bought at the
    last close, forward annual dividend per share (TTM when there is no
    forward figure; 0 when stopped), income and the growth used to project.

    ``amounts`` maps symbol → dollars (``None`` → ``default_amount``).
    Symbols missing from ``metrics`` or without a price get a note and no
    income.
    """
    by_symbol = {r['symbol']: r for r in metrics.to_dict('records')}
    rows = []
    for symbol, amount in amounts.items():
        amount = float(default_amount if amount is None else amount)
        m = by_symbol.get(symbol)
        price = None if m is None else m.get('last_close')
        if m is None or price is None or not price > 0:
            rows.append({'symbol': symbol, 'amount': amount, 'price': None, 'shares': 0.0,
                         'annual_dps': 0.0, 'annual_income': 0.0, 'monthly_income': 0.0,
                         'yield_on_cost': None, 'growth': 0.0, 'growth_source': 'none',
                         'note': 'no price data' if m is not None else 'not in watchlist'})
            continue
        dps = m.get('forward_dividend')
        note = ''
        if m.get('stopped'):
            dps, note = 0.0, 'stopped paying'
        elif dps is None or (isinstance(dps, float) and np.isnan(dps)):
            dps = m.get('ttm_dividend') or 0.0
            note = 'TTM (no forward figure)'
        elif m.get('variable'):
            note = 'variable: TTM used'
        shares = amount / price
        growth, source = projection_growth(m)
        income = shares * dps
        rows.append({'symbol': symbol, 'amount': amount, 'price': float(price),
                     'shares': shares, 'annual_dps': float(dps), 'annual_income': income,
                     'monthly_income': income / 12,
                     'yield_on_cost': income / amount if amount else None,
                     'growth': growth, 'growth_source': source, 'note': note})
    return pd.DataFrame(rows, columns=INCOME_COLUMNS)


def projected_ex_dates(divs: pd.DataFrame, as_of, months: int = 12) -> list[date]:
    """Estimated regular ex-dates for the next year: the estimated next
    ex-date, then one every median gap.

    With a known frequency, exactly ``payments_per_year`` dates (a 90-day
    median gap would otherwise fit five quarterly payments into 365 days);
    otherwise every date before ``as_of`` + ``months``. Empty for stopped or
    single-payment stocks.
    """
    first = next_ex_date_estimate(divs, as_of)
    if first is None:
        return []
    reg = regular_dividends(divs)
    gap = round(_median_gap_days(reg[reg['ex_date'] <= _ts(as_of)]['ex_date']))
    ppy = payments_per_year(frequency_of(divs))
    if ppy:
        return [(pd.Timestamp(first) + pd.Timedelta(days=gap * i)).date() for i in range(ppy)]
    end = _ts(as_of) + pd.DateOffset(months=months)
    out, nxt = [], pd.Timestamp(first)
    while nxt < end:
        out.append(nxt.date())
        nxt = nxt + pd.Timedelta(days=gap)
    return out


def payment_calendar(positions: pd.DataFrame, divs_by_symbol: dict[str, pd.DataFrame],
                     as_of, months: int = 12) -> pd.DataFrame:
    """Projected payments per calendar month over the next ``months``.

    Each position's annual income is split evenly across its projected
    ex-dates in the window, so the calendar sums to the annual income. Months
    are **ex-date months** (the data has no pay dates). Columns:
    ``month`` (first of month), ``symbol``, ``amount``.
    """
    rows = []
    for p in positions.itertuples(index=False):
        if not p.annual_income:
            continue
        dates = projected_ex_dates(divs_by_symbol.get(p.symbol, pd.DataFrame(
            columns=['ex_date', 'amount', 'dividend_type', 'frequency'])), as_of, months)
        if not dates:
            continue
        each = p.annual_income / len(dates)
        rows += [{'month': pd.Timestamp(d).to_period('M').to_timestamp(), 'symbol': p.symbol,
                  'amount': each} for d in dates]
    if not rows:
        return pd.DataFrame(columns=['month', 'symbol', 'amount'])
    return (pd.DataFrame(rows).groupby(['month', 'symbol'], as_index=False)['amount'].sum()
            .sort_values(['month', 'symbol']).reset_index(drop=True))


def project_income(positions: pd.DataFrame, years: int = PROJECTION_YEARS,
                   reinvest: bool = False) -> pd.DataFrame:
    """Year-by-year income and position value, per symbol.

    Each dividend grows at the position's ``growth``. Price assumption:
    **constant yield**, so the price grows at the same rate. With
    ``reinvest`` each year's income buys more shares at that year's price
    (annual compounding). Year 1 is the first year's income. Columns:
    ``year, symbol, shares, income, value``.
    """
    rows = []
    for p in positions.itertuples(index=False):
        if p.price is None or not p.shares:
            continue
        shares = p.shares
        for year in range(1, years + 1):
            factor = (1 + p.growth) ** (year - 1)
            dps, price = p.annual_dps * factor, p.price * factor
            income = shares * dps
            rows.append({'year': year, 'symbol': p.symbol, 'shares': shares,
                         'income': income, 'value': shares * price})
            if reinvest and price > 0:
                shares += income / price
    return pd.DataFrame(rows, columns=['year', 'symbol', 'shares', 'income', 'value'])


# ============================================================
# Total-return split
# ============================================================
TOTAL_RETURN_COLUMNS = [
    'symbol', 'start_date', 'end_date', 'start_close', 'end_close', 'years',
    'price_return', 'dividend_return', 'total_return', 'total_return_reinvested',
    'annualised_total', 'dividend_share', 'dividends', 'late_start',
]
#: A first close more than this many days after the window start means the
#: stock's price history starts inside the window (e.g. a later listing).
_LATE_START_DAYS = 7


def total_return_split(divs: pd.DataFrame, closes: pd.DataFrame, start, end) -> Optional[dict]:
    """Split one stock's return over [start, end] into price and dividends.

    Uses the first close on/after ``start`` and the last on/before ``end``.
    Every dividend (regular and special: cash is cash) with an ex-date after
    the start close and up to the end close counts.

    - ``price_return`` = end ÷ start − 1
    - ``dividend_return`` = sum of dividends ÷ start close (simple)
    - ``total_return`` = price + dividend (simple)
    - ``total_return_reinvested``: each dividend buys more shares at the
      first close on/after its ex-date
    - ``annualised_total``: of the reinvested total
    - ``dividend_share``: dividend return ÷ (|price| + dividend return), the
      part of the gross movement that came from dividends

    ``None`` when there are fewer than two closes in the window.
    """
    s, e = _ts(start), _ts(end)
    c = closes[(closes['date'] >= s) & (closes['date'] <= e)].sort_values('date')
    if len(c) < 2:
        return None
    d0, p0 = c['date'].iloc[0], float(c['close'].iloc[0])
    d1, p1 = c['date'].iloc[-1], float(c['close'].iloc[-1])
    if not (p0 > 0 and p1 > 0):
        return None
    win = divs[(divs['ex_date'] > d0) & (divs['ex_date'] <= d1)].sort_values('ex_date')
    price_ret = p1 / p0 - 1
    div_ret = float(win['amount'].sum()) / p0
    shares = 1.0
    if not win.empty:
        dates = c['date'].to_numpy(dtype='datetime64[ns]')
        px = c['close'].to_numpy(dtype=float)
        for ex, amount in zip(win['ex_date'], win['amount']):
            i = min(int(np.searchsorted(dates, np.datetime64(ex, 'ns'), side='left')),
                    len(px) - 1)
            shares += shares * float(amount) / px[i]
    total_re = shares * p1 / p0 - 1
    years = (d1 - d0).days / 365.25
    annual = (1 + total_re) ** (1 / years) - 1 if years > 0 and total_re > -1 else None
    gross = abs(price_ret) + div_ret
    return {
        'symbol': c['symbol'].iloc[0] if 'symbol' in c else None,
        'start_date': d0.date(), 'end_date': d1.date(),
        'start_close': p0, 'end_close': p1, 'years': round(years, 2),
        'price_return': price_ret, 'dividend_return': div_ret,
        'total_return': price_ret + div_ret, 'total_return_reinvested': total_re,
        'annualised_total': annual,
        'dividend_share': div_ret / gross if gross > 0 else None,
        'dividends': int(len(win)),
        'late_start': (d0 - s).days > _LATE_START_DAYS,
    }


def watchlist_total_returns(data: DividendData, start, end,
                            include_non_payers: bool = False) -> pd.DataFrame:
    """``total_return_split`` for each watchlist member with prices in the
    window (``TOTAL_RETURN_COLUMNS``), sorted by reinvested total return.
    Members with no dividend rows at all are skipped unless
    ``include_non_payers``."""
    divs_by = dict(tuple(data.dividends.groupby('symbol')))
    empty = data.dividends.iloc[0:0]
    rows = []
    for symbol, closes in data.closes.groupby('symbol'):
        divs = divs_by.get(symbol, empty)
        if divs.empty and not include_non_payers:
            continue
        r = total_return_split(divs, closes, start, end)
        if r is not None:
            rows.append(r)
    out = pd.DataFrame(rows, columns=TOTAL_RETURN_COLUMNS)
    return out.sort_values('total_return_reinvested', ascending=False).reset_index(drop=True)
