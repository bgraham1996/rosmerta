"""Find holes in stored EDGAR fundamentals (``fundamentals``), read-only.

Design: ``project/design/fundamentals-quality.md`` (D5). Built like ``gaps.py``:
``load_*`` read the DB, and everything else is pure on DataFrames.

**Expected quarters come from period ends, not labels.** The fetcher's Q1–Q4
labels are wrong for 52/53-week fiscal calendars (JNJ, KO, NVDA, …), so the
detector never trusts them to say which quarter is which. It takes the stock's
own quarter ends (rows labelled Q1–Q4, de-duplicated by ``period_end``) and
walks them in order: each step is rounded to whole quarters (~91 days), and a
step of two or more means quarters are missing in between. That works the same before and
after the label fix.

**Finding kinds** (``KINDS``, in report order):

- ``missing_quarter``: no quarter row near an expected quarter end between the
  stock's first and last stored quarter. ``detail`` notes when an FY row sits on
  that date (the usual case: Q4 is only in the 10-K and wasn't derived).
- ``missing_fields``: a field group (``FIELD_GROUPS``) entirely empty in a
  stored quarter. One finding per (quarter, group).
- ``label_clash``: two different period ends stored under one
  (fiscal year, label). Should be zero once labels are fixed.
- ``implausible``: gross profit above (positive) revenue, or a Q4 whose revenue is
  negative or a sliver of the other quarters' (a restated year, ``edgar_basis``).
  The fetcher no longer stores these, so any found predate the fix or come from
  elsewhere.
- ``stale``: the latest stored period ends more than ``STALE_DAYS`` before
  ``as_of`` (one quarter plus the 45-day filing lag).
- ``no_data``: a watchlist member with no EDGAR rows at all (foreign filers).
- ``behind_filings`` (only with ``filings``, i.e. ``check fundamentals
  --filings``): the company has filed a 10-Q/10-K for a period more than
  ``BEHIND_DAYS`` after the newest stored one. EDGAR's companyfacts summary
  lags some combined filers (DUK, PLD, SO in 2026), so a fresh fetch can't
  catch up (financials-coverage D6 a).

``since`` limits the period-based findings to period ends on or after that
date; expected quarters are still worked out over the whole history.
"""
from __future__ import annotations

from typing import Iterable, Optional

import pandas as pd

#: A normal quarter step in days. Steps are rounded to whole quarters, so
#: 52/53-week drift and 16-week quarters (84–119 days) count as one.
QUARTER_DAYS = 91.3
#: How far (days) an FY row may sit from a missing quarter end to be noted.
QUARTER_TOLERANCE = 20
#: Latest period older than this (days) is stale: one quarter + the 45-day filing lag.
STALE_DAYS = 135

MISSING_QUARTER, MISSING_FIELDS = 'missing_quarter', 'missing_fields'
LABEL_CLASH, STALE, NO_DATA = 'label_clash', 'stale', 'no_data'
BEHIND_FILINGS, IMPLAUSIBLE = 'behind_filings', 'implausible'
KINDS = [MISSING_QUARTER, MISSING_FIELDS, LABEL_CLASH, IMPLAUSIBLE, STALE, NO_DATA, BEHIND_FILINGS]
#: A filed report period this many days past the newest stored period is "behind".
BEHIND_DAYS = 20

#: Q4 revenue under this share of the other quarters' average is a restated
#: year subtracted from old quarters (SMG's real, seasonal Q4s reach 0.3).
MIN_Q4_REVENUE = 0.15

#: Field groups checked in each stored quarter. A group is empty when every
#: column in it is NULL.
FIELD_GROUPS = {
    'revenue': ['revenue'],
    'net_income': ['net_income'],
    'cash_flow': ['operating_cash_flow', 'capex', 'free_cash_flow'],
    'shares': ['shares_outstanding'],
    'eps': ['eps_basic', 'eps_diluted'],
}
FIELD_COLUMNS = [c for cols in FIELD_GROUPS.values() for c in cols]
QUARTER_LABELS = ('Q1', 'Q2', 'Q3', 'Q4')
FINDING_COLUMNS = ['symbol', 'kind', 'period_end', 'detail']


# ============================================================
# Loading (read-only)
# ============================================================
_MEMBERS_SQL = """
SELECT DISTINCT s.symbol
FROM watchlist_members wm
JOIN stocks s ON s.stock_id = wm.stock_id
WHERE wm.list_name = ANY(%s)
ORDER BY 1
"""

_ROWS_SQL = f"""
SELECT s.symbol, f.period_end, f.period_type, f.fiscal_year, {', '.join('f.' + c for c in FIELD_COLUMNS + ['gross_profit'])}
FROM fundamentals f
JOIN stocks s ON s.stock_id = f.stock_id
WHERE f.source = 'edgar' AND f.stock_id IN (
    SELECT stock_id FROM watchlist_members WHERE list_name = ANY(%s))
ORDER BY 1, 2, 3
"""

ROW_COLUMNS = ['symbol', 'period_end', 'period_type', 'fiscal_year'] + FIELD_COLUMNS + ['gross_profit']


def load_members(conn, lists: Iterable[str]) -> list[str]:
    """Distinct symbols in ``lists``."""
    with conn.cursor() as cur:
        cur.execute(_MEMBERS_SQL, (list(lists),))
        return [r[0] for r in cur.fetchall()]


def load_rows(conn, lists: Iterable[str]) -> pd.DataFrame:
    """Stored EDGAR fundamentals for the members of ``lists`` (``ROW_COLUMNS``;
    field values only matter as NULL / not NULL here)."""
    with conn.cursor() as cur:
        cur.execute(_ROWS_SQL, (list(lists),))
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=ROW_COLUMNS)
    df['period_end'] = pd.to_datetime(df['period_end'])
    return df


# ============================================================
# Detection (pure)
# ============================================================
def _quarters(rows: pd.DataFrame) -> pd.DataFrame:
    """One row per (symbol, quarter period_end): fields not-null if any row
    for that end has them (a label clash can split one quarter over two rows)."""
    q = rows[rows['period_type'].isin(QUARTER_LABELS)]
    if q.empty:
        return pd.DataFrame(columns=['symbol', 'period_end'] + FIELD_COLUMNS)
    present = q[FIELD_COLUMNS].notna()
    present[['symbol', 'period_end']] = q[['symbol', 'period_end']]
    return present.groupby(['symbol', 'period_end'], as_index=False)[FIELD_COLUMNS].any()


def expected_gaps(ends: list[pd.Timestamp]) -> list[pd.Timestamp]:
    """Approximate quarter ends missing between sorted ``ends``: a step holds
    ``round(step / QUARTER_DAYS) - 1`` missing quarters, spaced evenly. So a
    step only counts once it is ~1.5 quarters (≥ 137 days): 12/12/12/16-week
    calendars (PEP, COST) have real 112–119-day quarters."""
    missing = []
    for prev, nxt in zip(ends, ends[1:]):
        step = (nxt - prev).days
        n = round(step / QUARTER_DAYS) - 1
        for k in range(1, n + 1):
            missing.append((prev + pd.Timedelta(days=step * k / (n + 1))).normalize())
    return missing


def find_issues(rows: pd.DataFrame, members: Iterable[str],
                as_of: Optional[pd.Timestamp] = None,
                since: Optional[pd.Timestamp] = None,
                filings: Optional[dict] = None) -> pd.DataFrame:
    """Every finding for ``members`` (``FINDING_COLUMNS``), ordered by symbol,
    kind (``KINDS`` order) and period end. ``as_of`` defaults to today.
    ``filings`` maps symbol → ``(report_date, form, filing_date)`` of its newest
    10-Q/10-K (``EdgarFundamentalsFetcher.latest_periodic_filing``); without it
    there are no ``behind_filings`` findings."""
    as_of = pd.Timestamp(as_of if as_of is not None else pd.Timestamp.today()).normalize()
    since = pd.Timestamp(since) if since is not None else None
    out = []

    def keep(ts) -> bool:
        return since is None or ts >= since

    have = set(rows['symbol']) if not rows.empty else set()
    for sym in sorted(set(members) - have):
        out.append((sym, NO_DATA, pd.NaT, 'no EDGAR rows'))

    if not rows.empty:
        quarters = _quarters(rows)
        fy_ends = rows.loc[rows['period_type'] == 'FY'].groupby('symbol')['period_end'].apply(list)

        for sym, q in quarters.groupby('symbol'):
            ends = sorted(q['period_end'])
            fys = fy_ends.get(sym, [])
            for exp in expected_gaps(ends):
                if not keep(exp):
                    continue
                near_fy = [f for f in fys if abs((f - exp).days) <= QUARTER_TOLERANCE]
                detail = (f"FY row at {near_fy[0]:%Y-%m-%d}; quarter not stored" if near_fy
                          else 'no row near this date')
                out.append((sym, MISSING_QUARTER, exp, detail))
            for r in q.itertuples(index=False):
                if not keep(r.period_end):
                    continue
                for group, cols in FIELD_GROUPS.items():
                    if not any(getattr(r, c) for c in cols):
                        out.append((sym, MISSING_FIELDS, r.period_end, group))

        # Frames built without the column simply have none of these findings.
        gp, rev = (pd.to_numeric(rows[c], errors='coerce') if c in rows
                   else pd.Series(float('nan'), index=rows.index)
                   for c in ('gross_profit', 'revenue'))
        for r in rows[(rev > 0) & (gp > rev)].itertuples(index=False):
            if keep(r.period_end):
                out.append((r.symbol, IMPLAUSIBLE, r.period_end,
                            f"{r.period_type}: gross profit "
                            f"{float(r.gross_profit) / float(r.revenue):.2f}x revenue"))
        quarters = rows.assign(revenue=rev)[lambda d: d['period_type'].isin(['Q1', 'Q2', 'Q3', 'Q4'])
                                            & d['revenue'].notna()]
        for (sym, _), g in quarters.groupby(['symbol', 'fiscal_year']):
            q4, others = g[g['period_type'] == 'Q4'], g[g['period_type'] != 'Q4']['revenue']
            if len(q4) != 1 or len(others) != 3 or others.mean() <= 0:
                continue
            share = q4['revenue'].iloc[0] / others.mean()
            end = q4['period_end'].iloc[0]
            if share < MIN_Q4_REVENUE and keep(end):
                out.append((sym, IMPLAUSIBLE, end,
                            f"Q4: revenue {share:.2f}x the other quarters' average"))

        labelled = rows.drop_duplicates(['symbol', 'fiscal_year', 'period_type', 'period_end'])
        for (sym, fy, label), g in labelled.groupby(['symbol', 'fiscal_year', 'period_type']):
            if len(g) < 2:
                continue
            ends = sorted(g['period_end'])
            if not any(keep(e) for e in ends):
                continue
            out.append((sym, LABEL_CLASH, ends[0],
                        f"FY{fy} {label}: " + ', '.join(f"{e:%Y-%m-%d}" for e in ends)))

        for sym, latest in rows.groupby('symbol')['period_end'].max().items():
            age = (as_of - latest).days
            if age > STALE_DAYS:
                out.append((sym, STALE, latest, f"latest period {age} days old"))
            filed = (filings or {}).get(sym)
            if filed:
                report, form, filing_date = filed
                report = pd.Timestamp(report)
                if (report - latest).days > BEHIND_DAYS:
                    out.append((sym, BEHIND_FILINGS, latest,
                                f"{form} for {report:%Y-%m-%d} filed {filing_date}; "
                                f"stored to {latest:%Y-%m-%d}"))

    df = pd.DataFrame(out, columns=FINDING_COLUMNS)
    if df.empty:
        return df
    df['_k'] = df['kind'].map({k: i for i, k in enumerate(KINDS)})
    return (df.sort_values(['symbol', '_k', 'period_end'], na_position='first')
              .drop(columns='_k').reset_index(drop=True))


def summarise(issues: pd.DataFrame, symbols: Iterable[str]) -> pd.DataFrame:
    """One row per symbol: findings per kind (symbols with none included, all zero)."""
    symbols = sorted(set(symbols))
    out = pd.DataFrame(0, index=pd.Index(symbols, name='symbol'), columns=KINDS)
    if not issues.empty:
        counts = issues.groupby(['symbol', 'kind']).size().unstack(fill_value=0)
        out.update(counts.reindex(index=out.index, columns=KINDS).fillna(0))
    return out.astype(int).reset_index()


def field_coverage(rows: pd.DataFrame, since: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    """Stored quarters with each field group filled, per field group:
    ``group, quarters, filled, share``."""
    q = _quarters(rows) if not rows.empty else pd.DataFrame(columns=['period_end'] + FIELD_COLUMNS)
    if since is not None and not q.empty:
        q = q[q['period_end'] >= pd.Timestamp(since)]
    n = len(q)
    recs = []
    for group, cols in FIELD_GROUPS.items():
        filled = int(q[cols].any(axis=1).sum()) if n else 0
        recs.append((group, n, filled, filled / n if n else float('nan')))
    return pd.DataFrame(recs, columns=['group', 'quarters', 'filled', 'share'])
