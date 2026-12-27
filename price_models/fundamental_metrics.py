"""Derived fundamental metrics, computed at read time (financials-coverage D8).

Margins, returns, leverage and growth per stock and period end, from the
trailing-twelve-month table (``market_comparison.ttm_table``: drifting quarter
labels, year-to-date cash flow and split-basis share counts are handled
there). Nothing is stored: "fetchers persist, models compute". Pure functions
on DataFrames; no DB.

Per period (``METRIC_COLUMNS``):

- **Margins** on TTM revenue (NaN unless revenue > 0): ``gross_margin``,
  ``operating_margin``, ``net_margin``, ``fcf_margin``.
- **Returns** on the average of the period-end balance and the one a year
  earlier (just the period end when there's no year-earlier balance), NaN unless
  that average is > 0: ``roe`` (TTM net income ÷ equity) and ``roa`` (÷ total
  assets).
- **Leverage:** ``net_debt`` (total borrowings − cash; borrowings are the
  D4 b definition), and ``net_debt_to_op_income`` = net debt ÷ TTM operating
  income. Operating income stands in for EBITDA because D&A isn't stored, so
  it reads higher than a net debt / EBITDA ratio. NaN unless operating income
  > 0.
- **Cash quality:** ``ocf_to_net_income`` = TTM operating cash flow ÷ TTM net
  income (NaN unless net income > 0).
- **Growth** year on year, against the TTM row ending closest to 365 days
  earlier (within ``GROWTH_MATCH_DAYS``): ``revenue_growth`` (needs positive
  prior revenue) and ``op_income_growth`` (change ÷ |prior|, so loss → profit
  reads positive).

Interest cover is left out until ``InterestExpense`` is mapped (it shows as a
candidate in ``rosmerta check edgar-tags``). Banks and insurers have no gross
or operating line, so those metrics are NaN for them, which is correct.
``metrics_snapshot`` gives one row per stock as of a date, point in time (only
periods whose ``known_from`` has passed, ended within
``market_comparison.MAX_FUNDAMENTAL_AGE_DAYS``), with ``<metric>_rank``
percentiles.
"""
from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd

from price_models import market_comparison as mc

#: TTM flows and period-end balances the metrics need.
FLOW_FIELDS = ('revenue', 'gross_profit', 'operating_income', 'net_income',
               'operating_cash_flow', 'free_cash_flow')
STOCK_FIELDS = ('total_equity', 'total_assets', 'total_debt', 'cash_and_equivalents')
#: A prior-year TTM row must end within this many days of 365 days earlier.
GROWTH_MATCH_DAYS = 45

METRICS = ['gross_margin', 'operating_margin', 'net_margin', 'fcf_margin', 'roe', 'roa',
           'net_debt', 'net_debt_to_op_income', 'ocf_to_net_income', 'revenue_growth',
           'op_income_growth']
#: Metrics where lower is better (ranked the other way round).
LOWER_IS_BETTER = {'net_debt', 'net_debt_to_op_income'}
METRIC_COLUMNS = ['symbol', 'period_end', 'known_from'] + METRICS


def _ratio(num, den):
    """num ÷ den, NaN unless den > 0."""
    num, den = pd.Series(num, dtype=float), pd.Series(den, dtype=float)
    return (num / den.where(den > 0)).astype(float)


def _scaled_change(cur, prior):
    if pd.isna(cur) or pd.isna(prior) or prior == 0:
        return np.nan
    return float((cur - prior) / abs(prior))


def metrics_table(fundamentals: pd.DataFrame,
                  match_days: int = GROWTH_MATCH_DAYS) -> pd.DataFrame:
    """Every metric per stock and period end (``METRIC_COLUMNS``)."""
    t = mc.ttm_table(fundamentals, FLOW_FIELDS, STOCK_FIELDS)
    if t.empty:
        return pd.DataFrame(columns=METRIC_COLUMNS)
    out = []
    for sym, g in t.groupby('symbol'):
        g = g.sort_values('period_end').reset_index(drop=True)
        prior = []
        for end in g['period_end']:
            gap = ((end - g['period_end']).dt.days - 365).abs()
            near = gap[gap <= match_days]
            prior.append(near.idxmin() if not near.empty else None)

        def year_ago(col):
            return pd.Series([g.at[j, col] if j is not None else np.nan for j in prior],
                             dtype=float)

        def average(col):
            now, before = g[col].astype(float), year_ago(col)
            return now.where(before.isna(), (now + before) / 2.0)

        rev = g['revenue'].astype(float)
        op = g['operating_income'].astype(float)
        pairs = {c: [mc.growth_pair(g, c, i, j) for i, j in enumerate(prior)]
                 for c in ('revenue', 'operating_income')}
        m = pd.DataFrame({'symbol': sym, 'period_end': g['period_end'],
                          'known_from': g['known_from']})
        m['gross_margin'] = _ratio(g['gross_profit'], rev)
        m['operating_margin'] = _ratio(op, rev)
        m['net_margin'] = _ratio(g['net_income'], rev)
        m['fcf_margin'] = _ratio(g['free_cash_flow'], rev)
        m['roe'] = _ratio(g['net_income'], average('total_equity'))
        m['roa'] = _ratio(g['net_income'], average('total_assets'))
        m['net_debt'] = (g['total_debt'].astype(float)
                         - g['cash_and_equivalents'].astype(float))
        m['net_debt_to_op_income'] = _ratio(m['net_debt'], op)
        m['ocf_to_net_income'] = _ratio(g['operating_cash_flow'], g['net_income'])
        m['revenue_growth'] = [now / before - 1.0 if before > 0 else np.nan
                               for now, before in pairs['revenue']]
        m['op_income_growth'] = [_scaled_change(c, p) for c, p in pairs['operating_income']]
        out.append(m)
    return pd.concat(out, ignore_index=True)[METRIC_COLUMNS]


def metrics_snapshot(data: mc.ComparisonData, as_of=None,
                     max_age_days: int = mc.MAX_FUNDAMENTAL_AGE_DAYS) -> pd.DataFrame:
    """One row per member: its newest period known by ``as_of`` (default: the
    latest close), plus ``<metric>_rank`` percentiles across the members
    (1 = best; lower is better for net debt and its ratio). Members with no
    usable period get NaN metrics."""
    as_of = pd.Timestamp(as_of) if as_of is not None else data.prices.index.max()
    table = metrics_table(data.fundamentals)
    symbols = list(data.members['symbol']) if not data.members.empty else []
    if not table.empty:
        ok = ((table['known_from'] <= as_of)
              & ((as_of - table['period_end']).dt.days <= max_age_days))
        table = table[ok].sort_values('period_end').groupby('symbol').tail(1)
    snap = pd.DataFrame({'symbol': symbols}).merge(table, on='symbol', how='left')
    for m in METRICS:
        snap[f'{m}_rank'] = snap[m].rank(pct=True, ascending=m not in LOWER_IS_BETTER)
    snap.insert(1, 'as_of', as_of)
    return snap.reset_index(drop=True)
