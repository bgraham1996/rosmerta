"""Find and repair holes in stored price series (``price_bars``).

The scheduled refresh only extends each ticker forward from its last bar, so a
hole inside the history (a failed chunk, an IB outage) stays there. This module
finds those holes and refetches just those windows through the existing IB path.

**Which days are sessions?** Not from a holiday list: from the stored data
itself. A New York calendar day is a session when at least ``SESSION_SHARE`` of
the stocks normally present have bars that day (all stored equities at the bar
size, not just the list being checked), and its expected bar count is the most
common count that day. That handles holidays and half-days (4 hourly bars)
with no calendar dependency, and stays vendor- and exchange-agnostic. Its blind
spot is a day missing for *every* stock, which this can't see.

**What counts as a gap** for a stock, between its first and last stored bar
(before the first bar is not a gap: the listing or history start is unknown):

- ``missing``: a session with no bars at all;
- ``partial``: a session with fewer bars than expected that day (except the
  stock's first stored day: an IPO opens mid-session);
- ``stale``: sessions after the stock's last bar, up to the latest session
  (normally the refresh's job; reported so a dead ticker shows up).

Consecutive gap sessions merge into one **window**, which is what a repair
refetches (upsert, so it's idempotent). Layers: ``load_*`` read; everything
from ``sessions`` to ``plan_repairs`` is pure on DataFrames; ``repair`` calls
the IB fetcher (one fresh connection per window, as bulk price does).
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Callable, Iterable, Optional

import pandas as pd

#: Day boundaries and session dates are New York calendar dates.
MARKET_TZ = 'America/New_York'
#: A day is a session when at least this share of the usual number of stocks have bars.
SESSION_SHARE = 0.5
#: "Usual number": rolling median of stocks per day over this many days (centred).
SESSION_WINDOW = 21
#: Gap kinds, in report order.
MISSING, PARTIAL, STALE = 'missing', 'partial', 'stale'
GAP_COLUMNS = ['symbol', 'kind', 'start', 'end', 'sessions', 'bars_missing']
#: A repair run refetches at most this many windows unless told otherwise.
MAX_WINDOWS = 20
#: Seconds between window fetches (IB pacing courtesy; each fetch also sleeps per chunk).
REPAIR_DELAY = 2.0


# ============================================================
# Loading (read-only)
# ============================================================
_STOCK_DAYS_SQL = f"""
SELECT s.symbol, (pb.timestamp AT TIME ZONE '{MARKET_TZ}')::date AS day, count(*) AS bars
FROM price_bars pb
JOIN stocks s ON s.stock_id = pb.stock_id
WHERE pb.bar_size = %s AND s.stock_id IN (
    SELECT stock_id FROM watchlist_members WHERE list_name = ANY(%s))
GROUP BY 1, 2
ORDER BY 1, 2
"""

_REFERENCE_SQL = f"""
WITH d AS (
    SELECT pb.stock_id, (pb.timestamp AT TIME ZONE '{MARKET_TZ}')::date AS day,
           count(*) AS bars
    FROM price_bars pb
    JOIN stocks s ON s.stock_id = pb.stock_id
    WHERE pb.bar_size = %s AND s.sec_type = 'STK'
    GROUP BY 1, 2
)
SELECT day, count(*) AS stocks, mode() WITHIN GROUP (ORDER BY bars) AS expected
FROM d GROUP BY day ORDER BY day
"""


def load_stock_days(conn, lists: Iterable[str], bar_size: str = '1 hour') -> pd.DataFrame:
    """Bars per stock per New York day for the members of ``lists``:
    ``symbol, day, bars``."""
    with conn.cursor() as cur:
        cur.execute(_STOCK_DAYS_SQL, (bar_size, list(lists)))
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=['symbol', 'day', 'bars'])
    df['day'] = pd.to_datetime(df['day'])
    df['bars'] = df['bars'].astype(int)
    return df


def load_reference_days(conn, bar_size: str = '1 hour') -> pd.DataFrame:
    """Across every stored equity: stocks with bars and the most common bar
    count, per New York day: ``day, stocks, expected``."""
    with conn.cursor() as cur:
        cur.execute(_REFERENCE_SQL, (bar_size,))
        rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=['day', 'stocks', 'expected'])
    df['day'] = pd.to_datetime(df['day'])
    df[['stocks', 'expected']] = df[['stocks', 'expected']].astype(int)
    return df


# ============================================================
# Detection (pure)
# ============================================================
def sessions(reference: pd.DataFrame, share: float = SESSION_SHARE,
             window: int = SESSION_WINDOW) -> pd.DataFrame:
    """Session days with their expected bar count: ``day, expected``.

    A day qualifies when its stock count is at least ``share`` × the centred
    rolling median count, so the universe growing over the years doesn't
    turn early days into non-sessions.
    """
    if reference.empty:
        return pd.DataFrame(columns=['day', 'expected'])
    ref = reference.sort_values('day').reset_index(drop=True)
    usual = ref['stocks'].rolling(window, center=True, min_periods=1).median()
    keep = ref['stocks'] >= share * usual
    return ref.loc[keep, ['day', 'expected']].reset_index(drop=True)


def _runs(days: list, order: dict) -> list[list]:
    """Split session days into runs of consecutive sessions (by position)."""
    runs, cur = [], []
    for d in days:
        if cur and order[d] != order[cur[-1]] + 1:
            runs.append(cur)
            cur = []
        cur.append(d)
    if cur:
        runs.append(cur)
    return runs


def find_gaps(stock_days: pd.DataFrame, session_days: pd.DataFrame,
              include_stale: bool = True) -> pd.DataFrame:
    """Gap windows per stock (``GAP_COLUMNS``), ordered by symbol and start.

    ``start``/``end`` are the first and last session of the window (NY dates),
    ``sessions`` how many sessions it spans, ``bars_missing`` the expected
    bars it lacks.
    """
    if stock_days.empty or session_days.empty:
        return pd.DataFrame(columns=GAP_COLUMNS)
    expected = session_days.set_index('day')['expected']
    order = {d: i for i, d in enumerate(expected.index)}
    latest = expected.index.max()
    out = []
    for sym, g in stock_days.groupby('symbol'):
        have = g.set_index('day')['bars']
        first, last = have.index.min(), have.index.max()
        span = expected.loc[first:last]
        got = have.reindex(span.index).fillna(0).astype(int)
        short = got < span
        # a short first day is how a new listing looks (an IPO opens mid-session)
        if len(short) and first in short.index:
            short[first] = False
        flagged = {d: (MISSING if got[d] == 0 else PARTIAL) for d in span.index[short]}
        # a run is one window; it's 'missing' if any day in it has no bars at all
        for run in _runs(list(flagged), order):
            kind = MISSING if any(flagged[d] == MISSING for d in run) else PARTIAL
            out.append({'symbol': sym, 'kind': kind, 'start': run[0], 'end': run[-1],
                        'sessions': len(run),
                        'bars_missing': int(sum(span[d] - got[d] for d in run))})
        if include_stale and last < latest:
            tail = expected.loc[last:].iloc[1:]
            if len(tail):
                out.append({'symbol': sym, 'kind': STALE, 'start': tail.index[0],
                            'end': tail.index[-1], 'sessions': len(tail),
                            'bars_missing': int(tail.sum())})
    if not out:
        return pd.DataFrame(columns=GAP_COLUMNS)
    return pd.DataFrame(out, columns=GAP_COLUMNS).sort_values(
        ['symbol', 'start'], ignore_index=True)


def summarise(gaps: pd.DataFrame, symbols: Iterable[str]) -> pd.DataFrame:
    """One row per symbol checked: gap windows and missing bars per kind
    (symbols with no gaps included, all zero)."""
    symbols = sorted(set(symbols))
    cols = ['windows', 'missing_sessions', 'partial_sessions', 'stale_sessions', 'bars_missing']
    if gaps.empty:
        return pd.DataFrame(0, index=pd.Index(symbols, name='symbol'), columns=cols).reset_index()
    g = gaps.groupby('symbol')
    by_kind = gaps.pivot_table(index='symbol', columns='kind', values='sessions',
                               aggfunc='sum', fill_value=0)
    out = pd.DataFrame(index=pd.Index(symbols, name='symbol'))
    out['windows'] = g.size()
    for kind in (MISSING, PARTIAL, STALE):
        out[f'{kind}_sessions'] = by_kind[kind] if kind in by_kind else 0
    out['bars_missing'] = g['bars_missing'].sum()
    return out.fillna(0).astype(int).reset_index()


# ============================================================
# Repair
# ============================================================
@dataclass
class RepairResult:
    symbol: str
    kind: str
    start: pd.Timestamp
    end: pd.Timestamp
    status: str     # 'fetched' (no recheck) / 'filled' / 'partly filled' / 'not filled' / 'error'
    bars_fetched: int = 0
    note: str = ''


def plan_repairs(gaps: pd.DataFrame, kinds: Iterable[str] = (MISSING, PARTIAL),
                 max_windows: int = MAX_WINDOWS) -> pd.DataFrame:
    """The windows a repair would refetch: ``kinds`` only (stale is the
    refresh's job), biggest holes first, at most ``max_windows``. Adds the
    fetch bounds ``fetch_start`` (the first session) and ``fetch_end`` (the day
    after the last, since bounds are UTC midnights)."""
    plan = gaps[gaps['kind'].isin(list(kinds))].copy()
    plan = plan.sort_values(['bars_missing', 'symbol'], ascending=[False, True])
    plan = plan.head(max_windows).reset_index(drop=True)
    plan['fetch_start'] = plan['start'].dt.strftime('%Y-%m-%d')
    plan['fetch_end'] = (plan['end'] + timedelta(days=1)).dt.strftime('%Y-%m-%d')
    return plan


def repair(plan: pd.DataFrame, fetch: Callable[[str, str, str], object],
           recheck: Optional[Callable[[], pd.DataFrame]] = None,
           delay: float = REPAIR_DELAY, sleep: Callable[[float], None] = time.sleep,
           on_window: Optional[Callable[[int, RepairResult], None]] = None) -> list[RepairResult]:
    """Refetch each planned window with ``fetch(symbol, start, end)``, which
    returns an object with ``status``, ``records`` and ``error`` (a
    ``bulk_fetch.FetchResult``). With ``recheck`` (re-runs detection on fresh
    data), each window is then marked filled / partly filled / not filled by
    whether it still shows up; IB has no data for some windows (e.g. a halt),
    and those stay "not filled"."""
    results = []
    for i, w in enumerate(plan.itertuples()):
        try:
            res = fetch(w.symbol, w.fetch_start, w.fetch_end)
            if res.status == 'error':
                r = RepairResult(w.symbol, w.kind, w.start, w.end, 'error', 0, res.error or '')
            else:
                r = RepairResult(w.symbol, w.kind, w.start, w.end, 'fetched',
                                 int(res.records or 0), res.error or '')
        except Exception as exc:          # one bad window never stops the run
            r = RepairResult(w.symbol, w.kind, w.start, w.end, 'error', 0, str(exc))
        results.append(r)
        if on_window:
            on_window(i, r)
        if i < len(plan) - 1:
            sleep(delay)
    if recheck is not None:
        after = recheck()
        for r in results:
            if r.status == 'error':
                continue
            left = after[(after['symbol'] == r.symbol) & (after['start'] <= r.end)
                         & (after['end'] >= r.start) & (after['kind'] != STALE)]
            if left.empty:
                r.status = 'filled'
            elif left['bars_missing'].sum() < _planned_bars(plan, r):
                r.status = 'partly filled'
            else:
                r.status = 'not filled'
    return results


def _planned_bars(plan: pd.DataFrame, r: RepairResult) -> int:
    row = plan[(plan['symbol'] == r.symbol) & (plan['start'] == r.start)]
    return int(row['bars_missing'].iloc[0]) if len(row) else 0
