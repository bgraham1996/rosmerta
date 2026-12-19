"""Exchange rates read from stored FX pairs (board item "Exchange rate data acquisition").

FX pairs are ordinary ``stocks`` rows with ``sec_type = 'CASH'`` (``GBPUSD``,
``EURUSD``, ``EURGBP``: base then quote), their candles in ``price_bars`` as IB
MIDPOINT bars at ``'1 day'`` and ``'1 hour'``. A pair's close is the price of
one unit of the base in the quote currency: GBPUSD 1.27 means £1 = $1.27.

``load_fx_closes`` reads the closes (the only DB access here). ``fx_rate`` is
pure. It answers any direction: a stored pair as is, its inverse (USD→GBP =
1 / GBPUSD), or a cross through a common currency when neither is stored
(e.g. EUR→JPY via USD once a USDJPY pair exists). The base, quote and common
currency all come from the stored symbols, so nothing is hard-wired.
"""
from __future__ import annotations

import os
from typing import Optional

import numpy as np
import pandas as pd

#: Base currency when ``ROSMERTA_BASE_CURRENCY`` isn't set (design cross-currency.md D1;
#: bg chose USD on 2026-12-19, so an all-USD book shows no conversion by default).
DEFAULT_BASE_CURRENCY = 'USD'
#: Daily FX bars are dated by trading day; their close is struck at 17:00 New
#: York, so a daily close counts from 22:00 UTC that day (never earlier, so a
#: lookup can't see a close before it happened; up to an hour late in summer).
DAILY_CLOSE_UTC_HOUR = 22
#: A rate older than this (days) at the lookup time isn't used (NaN instead).
MAX_RATE_AGE_DAYS = 7


def base_currency() -> str:
    """``ROSMERTA_BASE_CURRENCY`` (upper-cased), default ``USD`` (bg, 2026-12-19)."""
    return (os.environ.get('ROSMERTA_BASE_CURRENCY') or DEFAULT_BASE_CURRENCY).strip().upper()

_CLOSES_SQL = """
SELECT s.symbol, p.timestamp, p.close
FROM price_bars p JOIN stocks s USING (stock_id)
WHERE s.sec_type = 'CASH' AND p.bar_size = %s
  AND (%s::timestamptz IS NULL OR p.timestamp >= %s::timestamptz)
  AND (%s::timestamptz IS NULL OR p.timestamp <= %s::timestamptz)
ORDER BY p.timestamp
"""


def load_fx_closes(conn, bar_size: str = '1 day', start=None, end=None) -> pd.DataFrame:
    """Wide closes of every stored FX pair: UTC timestamp × pair symbol (read-only)."""
    with conn.cursor() as cur:
        cur.execute(_CLOSES_SQL, (bar_size, start, start, end, end))
        rows = cur.fetchall()
    if not rows:
        return pd.DataFrame(dtype=float)
    df = pd.DataFrame(rows, columns=['symbol', 'timestamp', 'close'])
    df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)
    df['close'] = df['close'].astype(float)
    wide = df.pivot_table(index='timestamp', columns='symbol', values='close', aggfunc='last')
    wide.columns.name = None
    return wide.sort_index()


def _pairs(columns) -> dict:
    """``{(base, quote): symbol}`` for six-letter pair columns."""
    return {(c[:3], c[3:]): c for c in columns if isinstance(c, str) and len(c) == 6}


def _direct(closes: pd.DataFrame, pairs: dict, base: str, quote: str) -> Optional[pd.Series]:
    if (base, quote) in pairs:
        return closes[pairs[(base, quote)]]
    if (quote, base) in pairs:
        s = closes[pairs[(quote, base)]]
        return 1.0 / s.where(s > 0)
    return None


def fx_rate(closes: pd.DataFrame, base: str, quote: str) -> pd.Series:
    """Units of ``quote`` per one ``base``, per timestamp (named ``BASEQUOTE``).

    Uses the stored pair, else its inverse, else a cross through the first
    common currency that links both (rows where either leg is missing are
    NaN, never filled). ``base == quote`` gives 1.0. Raises ``KeyError`` when
    no stored pair connects them.
    """
    base, quote = base.upper(), quote.upper()
    name = f'{base}{quote}'
    if base == quote:
        return pd.Series(1.0, index=closes.index, name=name)
    pairs = _pairs(closes.columns)
    direct = _direct(closes, pairs, base, quote)
    if direct is not None:
        return direct.astype(float).rename(name)
    currencies = sorted({c for pair in pairs for c in pair} - {base, quote})
    for via in currencies:
        leg1 = _direct(closes, pairs, base, via)
        leg2 = _direct(closes, pairs, via, quote)
        if leg1 is not None and leg2 is not None:
            return (leg1 * leg2).astype(float).rename(name)
    raise KeyError(f'no stored FX pair links {base} and {quote} '
                   f'(stored: {", ".join(sorted(pairs.values())) or "none"})')


def rate_series(hourly: pd.DataFrame, daily: pd.DataFrame, from_ccy: str, to_ccy: str) -> pd.Series:
    """One time series of ``from_ccy`` → ``to_ccy``: hourly closes where stored,
    daily closes (counted from ``DAILY_CLOSE_UTC_HOUR`` on their date) for the
    rest. Where both exist at one instant, hourly wins. Raises ``KeyError``
    when no stored pair links the two currencies."""
    parts = []
    if daily is not None and not daily.empty:
        d = fx_rate(daily, from_ccy, to_ccy).dropna()
        d.index = pd.DatetimeIndex(d.index).normalize() + pd.Timedelta(hours=DAILY_CLOSE_UTC_HOUR)
        parts.append(d)
    if hourly is not None and not hourly.empty:
        parts.append(fx_rate(hourly, from_ccy, to_ccy).dropna())
    if not parts:
        raise KeyError(f'no FX closes loaded for {from_ccy}/{to_ccy}')
    s = pd.concat(parts).sort_index(kind='stable')
    return s[~s.index.duplicated(keep='last')].rename(f'{from_ccy.upper()}{to_ccy.upper()}')


def rate_at(rates: pd.Series, times, max_age_days: int = MAX_RATE_AGE_DAYS) -> np.ndarray:
    """The rate in force at each of ``times`` (the latest at or before it), NaN
    before the first rate or when the latest is older than ``max_age_days``."""
    t = pd.DatetimeIndex(pd.to_datetime(pd.Series(times), utc=True, format='mixed'))
    out = np.full(len(t), np.nan)
    if rates is None or rates.empty or not len(t):
        return out
    idx = pd.DatetimeIndex(rates.index)
    pos = idx.searchsorted(t, side='right') - 1
    ok = pos >= 0
    vals = rates.to_numpy(dtype=float)
    out[ok] = vals[pos[ok]]
    age = (t - idx[np.clip(pos, 0, None)]).total_seconds().to_numpy()
    out[ok & (age > max_age_days * 86400)] = np.nan
    return out


def convert(amounts: pd.Series, closes: pd.DataFrame, from_ccy: str, to_ccy: str) -> pd.Series:
    """``amounts`` in ``from_ccy`` converted to ``to_ccy`` at the rate in force
    at each timestamp (the latest rate at or before it; NaN before the first)."""
    rate = fx_rate(closes, from_ccy, to_ccy).dropna()
    idx = pd.DatetimeIndex(amounts.index)
    if rate.empty:
        return pd.Series(float('nan'), index=amounts.index, name=amounts.name)
    if idx.tz is None and rate.index.tz is not None:
        idx = idx.tz_localize(rate.index.tz)
    at = rate.reindex(rate.index.union(idx)).ffill().reindex(idx)
    return pd.Series(amounts.to_numpy(dtype=float) * at.to_numpy(), index=amounts.index,
                     name=amounts.name)
