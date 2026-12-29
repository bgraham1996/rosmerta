"""Hourly bars for futures, rolled up from stored sub-hourly ones.

ES is fetched at one minute, but hourly bars are what the analysis layer reads
for hourly to monthly timeframes (design futures-analysis.md D2). They are
derived rows: rerun after each fetch (``futures continuous`` does) and any row
is rebuilt from the finer bars.

A continuous series is rolled up **from the series itself**, not spliced again
from hourly contracts, and always in full: a new front contract rescales the
whole adjusted history, so refreshing only the recent hours would leave a
false price jump.
"""
from datetime import timedelta

from pandas import DataFrame, to_datetime

from price_retrival import continuous, futures, ohlcv_store
from utils.bars import OHLCV_AGG

HOURLY = '1 hour'


def roll_up_candles(candles):
    """Finer ``(ts, o, h, l, c, v)`` candles → one per clock hour (UTC), in order.
    An hour with no bars is left out."""
    if not candles:
        return []
    df = DataFrame(candles, columns=['timestamp', *OHLCV_AGG]).sort_values('timestamp')
    df['timestamp'] = to_datetime(df['timestamp'], utc=True).dt.floor('h')
    df = df.astype({col: float for col in OHLCV_AGG})
    out = df.groupby('timestamp').agg(OHLCV_AGG)
    return [(ts.to_pydatetime(), o, h, l, c, int(v))
            for ts, o, h, l, c, v in out.itertuples(name=None)]


def _roll_up_one(conn, stock_id, symbol, source, adjusted):
    rows = ohlcv_store.read_bars(conn, stock_id, bar_size=source)
    hours = roll_up_candles([r[1:] for r in rows])
    if not hours:
        return 0
    if adjusted:
        older = ohlcv_store.read_bars(conn, stock_id, bar_size=HOURLY,
                                      end=hours[0][0] - timedelta(seconds=1))
        if older:
            raise ValueError(
                f"{symbol} has {len(older)} hourly bars from before its '{source}' bars start. "
                "Rolling up would rescale only the later ones and leave a false price jump")
    return ohlcv_store.upsert_bars(conn, stock_id, hours, bar_size=HOURLY)


def roll_up_root(conn, root, series_symbol, source='1 min'):
    """Store hourly bars for a continuous series and every contract of ``root``
    that has ``source`` bars. Returns ``{symbol: hours written}``.

    The series' stored rolls are copied to the hourly size too, so a later
    hourly ``futures continuous`` reuses the same dates and ratios.
    """
    if source == HOURLY:
        raise ValueError("nothing to roll up: the source is already hourly")
    series_id = futures.resolve_stock_id(conn, series_symbol)
    if series_id is None:
        raise ValueError(f"no stored series {series_symbol}")
    written = {series_symbol: _roll_up_one(conn, series_id, series_symbol, source, adjusted=True)}
    contracts = futures.get_child_contracts(conn, root)
    for stock_id, symbol, *_ in contracts:
        written[symbol] = _roll_up_one(conn, stock_id, symbol, source, adjusted=False)
    rolls = [{'from': a, 'to': b, **roll}
             for (a, b), roll in continuous.load_rolls(conn, series_symbol, source).items()]
    continuous.save_rolls(conn, series_id, HOURLY, rolls, {c[1]: c[0] for c in contracts})
    conn.commit()
    return {symbol: n for symbol, n in written.items() if n}
