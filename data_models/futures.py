"""Finding futures contracts from a root (read-only; design futures-analysis.md D6).

A root (``ES``) has contracts (``ESZ26``) and a continuous series (``ES.c1``),
all ``stocks`` rows. These helpers say which contracts exist, which one the
series was following on a given day, and when it switched. Registering, fetching
and building them is ``price_retrival``'s job.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone

import pandas as pd

from utils.bars import session_date

logger = logging.getLogger(__name__)

CONTRACT_COLUMNS = ['symbol', 'expiry', 'multiplier', 'first_bar', 'last_bar']
ROLL_COLUMNS = ['from', 'to', 'roll_ts', 'ratio', 'method']

_TERMS_SQL = """
SELECT r.symbol, s.exchange, s.expiry, COALESCE(s.multiplier, (
    SELECT CASE WHEN MIN(c.multiplier) = MAX(c.multiplier) THEN MIN(c.multiplier) END
    FROM stocks c WHERE c.parent_stock_id = s.parent_stock_id AND c.sec_type = 'FUT'))
FROM stocks s LEFT JOIN stocks r ON r.stock_id = s.parent_stock_id
WHERE s.stock_id = %s
"""

_CONTRACTS_SQL = """
SELECT s.symbol, s.expiry, s.multiplier, MIN(p.timestamp), MAX(p.timestamp)
FROM stocks s
JOIN stocks r ON r.stock_id = s.parent_stock_id
LEFT JOIN price_bars p ON p.stock_id = s.stock_id
WHERE r.symbol = %s AND s.sec_type = 'FUT'
GROUP BY s.stock_id, s.symbol, s.expiry, s.multiplier
ORDER BY s.expiry
"""

_ROLLS_SQL = """
SELECT r.bar_size, f.symbol, t.symbol, r.roll_ts, r.ratio, r.method, t.expiry
FROM futures_roll r
JOIN stocks s ON s.stock_id = r.series_stock_id
JOIN stocks f ON f.stock_id = r.from_stock_id
JOIN stocks t ON t.stock_id = r.to_stock_id
WHERE s.symbol = %s
ORDER BY r.bar_size, r.seq
"""

_FIRST_BAR_SQL = """
SELECT MIN(p.timestamp) FROM price_bars p JOIN stocks s ON s.stock_id = p.stock_id
WHERE s.symbol = %s AND p.bar_size = %s
"""


def _rows(conn, sql, params):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def contract_terms(conn, stock_id) -> dict:
    """``{root, exchange, expiry, multiplier}`` of a contract or continuous series.

    A series has no expiry, and takes its multiplier from its contracts
    (``None`` if they disagree).
    """
    root, exchange, expiry, multiplier = _rows(conn, _TERMS_SQL, (stock_id,))[0]
    return {'root': root, 'exchange': exchange, 'expiry': expiry,
            'multiplier': None if multiplier is None else float(multiplier)}


def contracts(conn, root: str) -> pd.DataFrame:
    """Every contract of ``root`` in expiry order, with its first and last stored
    bar at any bar size (``NaT`` if none): ``CONTRACT_COLUMNS``."""
    df = pd.DataFrame(_rows(conn, _CONTRACTS_SQL, (root,)), columns=CONTRACT_COLUMNS)
    df['multiplier'] = df['multiplier'].astype(float)
    for col in ('first_bar', 'last_bar'):
        df[col] = pd.to_datetime(df[col], utc=True)
    return df


def _schedule(conn, series):
    """``(bar_size, rows)`` of the stored schedule that reaches furthest, hourly
    when several do. Rows are ``(from, to, roll_ts, ratio, method, to_expiry)``."""
    by_size = {}
    for size, *row in _rows(conn, _ROLLS_SQL, (series,)):
        by_size.setdefault(size, []).append(row)
    if not by_size:
        return None, []
    size = max(by_size, key=lambda s: (by_size[s][-1][2], s == '1 hour'))
    return size, by_size[size]


def rolls(conn, series: str) -> pd.DataFrame:
    """When a continuous series (``ES.c1``) switched contract, oldest first:
    ``ROLL_COLUMNS`` (empty if no schedule is stored)."""
    df = pd.DataFrame([r[:5] for r in _schedule(conn, series)[1]], columns=ROLL_COLUMNS)
    df['roll_ts'] = pd.to_datetime(df['roll_ts'], utc=True)
    return df


def active_contract(conn, root: str, as_of=None) -> str | None:
    """The contract ``<root>.c1`` was following at ``as_of`` (default: now).

    This follows trading volume, so it can differ from the nearest expiry
    (``price_retrival.futures.get_front_contract``) in the days before one.
    ``as_of`` is a time, or a ``date`` meaning that trading day. A switch since the
    series was last built isn't known yet, so keep the series up to date.

    ``None`` with a logged warning when the stored schedule can't say: none
    stored, before the series starts, or after its newest contract expired.
    """
    series = f'{root}.c1'
    size, schedule = _schedule(conn, series)
    if not schedule:
        logger.warning('%s has no stored roll schedule', series)
        return None
    by_day = isinstance(as_of, date) and not isinstance(as_of, datetime)
    if by_day:
        day = as_of
    else:
        as_of = datetime.now(timezone.utc) if as_of is None else as_of
        if as_of.tzinfo is None:
            as_of = as_of.replace(tzinfo=timezone.utc)
        day = session_date(as_of, 'FUT')

    first_bar = _rows(conn, _FIRST_BAR_SQL, (series, size))[0][0]
    if first_bar is None or day < session_date(first_bar, 'FUT'):
        logger.warning('%s has no bars as early as %s', series, day)
        return None
    if day > schedule[-1][5]:
        logger.warning('%s stops at %s, which expired on %s: fetch newer bars and rebuild it',
                       series, schedule[-1][1], schedule[-1][5])
        return None
    active = schedule[0][0]
    for _from, to, roll_ts, *_ in schedule:
        if (session_date(roll_ts, 'FUT') <= day) if by_day else (roll_ts <= as_of):
            active = to
    return active
