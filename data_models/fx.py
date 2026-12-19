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

from typing import Optional

import pandas as pd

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
