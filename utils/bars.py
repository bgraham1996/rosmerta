"""Utilities for working with OHLCV bar data.

Currently provides timeframe aggregation (resampling hourly bars to coarser
timeframes). Designed to be consumed by Asset and any future class that
holds bar-shaped data (e.g. Pair spreads, synthetic instruments).
"""

from pandas import DataFrame, DatetimeIndex, Series, Timedelta, to_datetime


# OHLCV aggregation rules — applied column-wise during resampling.
# These are the standard conventions for rolling up bar data to a coarser
# timeframe and should not be changed without good reason.
OHLCV_AGG = {
    "open": "first",
    "high": "max",
    "low": "min",
    "close": "last",
    "volume": "sum",
}

# Analysis timeframes that correspond directly to a stored ``price_bars``
# ``bar_size`` (the IB barSizeSetting string). Under "read-what-you-ask"
# (board item "Bar size in the analysis layer") these are read straight from
# the DB at that granularity — no resampling. Both ``'1min'`` and ``'minute'``
# are accepted spellings for 1-minute.
TIMEFRAME_BAR_SIZE = {
    "1min":   "1 min",
    "minute": "1 min",
    "5min":   "5 mins",
    "15min":  "15 mins",
    "30min":  "30 mins",
    "hourly": "1 hour",
}

# Pandas resample rules for each supported coarser (calendar) timeframe.
# These are resampled UP from the hourly base, as the analysis layer always
# has. 'B' — business day; 'W-FRI' — week ending Friday; 'BME' — business
# month end.
RESAMPLE_RULES = {
    "daily":   "B",
    "weekly":  "W-FRI",
    "monthly": "BME",
}

VALID_TIMEFRAMES = set(TIMEFRAME_BAR_SIZE) | set(RESAMPLE_RULES)


# Trading-day rules per ``stocks.sec_type`` (design cross-currency.md D7):
# (time zone, hours added before taking the date). A bar belongs to the date of
# its instant in that zone after the shift, so FX and CME futures, whose
# sessions cross midnight UTC, roll at 17:00 local instead of at UTC midnight.
#   STK      New York date (the same as the UTC date for regular-hours bars)
#   CASH     New York, +7 h: the FX day rolls at 17:00 New York
#   FUT etc. Chicago, +7 h: CME Globex rolls at 17:00 Chicago
SESSION_RULES = {
    "STK":     ("America/New_York", 0),
    "CASH":    ("America/New_York", 7),
    "FUT":     ("America/Chicago", 7),
    "CONTFUT": ("America/Chicago", 7),
    "FUTROOT": ("America/Chicago", 7),
}


# Session open and close, in minutes from an exchange-local midnight, for counting
# bars per day. FX trades around the clock; CME and CBOT index futures 17:00-16:00
# Chicago (23 hours). Stocks count an 8-hour day, the long-standing convention
# for look-aheads. SESSION_RULES also puts these European hours on the right day.
_CME_SESSION = (0, 1380)
_SESSION_MINUTES = {"STK": (0, 480), "CASH": (0, 1440), "FUT": _CME_SESSION, "CONTFUT": _CME_SESSION}
_EXCHANGE_SESSIONS = {
    "EUREX": (135, 1325),    # 02:15-22:05 Frankfurt in summer; opens 01:15 in winter
    "ICEEU": (60, 1260),     # 01:00-21:00 London
}
_BAR_MINUTES = {"minute": 1, "1min": 1, "5min": 5, "15min": 15, "30min": 30, "hourly": 60}


def bars_per_day(timeframe: str, sec_type: str = "STK", exchange: str = None):
    """Bars of ``timeframe`` in one trading day of ``sec_type``: a whole number
    for intraday bars, 1 for daily, 1/5 for weekly, ``None`` for monthly.
    ``exchange`` matters only for futures, whose hours differ by venue."""
    if timeframe in _BAR_MINUTES:
        opens, closes = _SESSION_MINUTES.get(sec_type, _SESSION_MINUTES["STK"])
        if sec_type in ("FUT", "CONTFUT"):
            opens, closes = _EXCHANGE_SESSIONS.get(exchange, (opens, closes))
        size = _BAR_MINUTES[timeframe]
        # Bars start on the clock, so a 01:15 open still has a bar for that hour.
        return -(-closes // size) - opens // size
    return {"daily": 1, "weekly": 1 / 5}.get(timeframe)


def session_day(timestamps, sec_type: str = "STK") -> Series:
    """Trading day of each instant for ``sec_type`` (``SESSION_RULES``), as
    tz-aware UTC midnights. Naive timestamps are taken as UTC; an unknown
    ``sec_type`` uses the ``STK`` rule."""
    tz, hours = SESSION_RULES.get(sec_type or "STK", SESSION_RULES["STK"])
    ts = to_datetime(Series(timestamps), utc=True)
    local = ts.dt.tz_convert(tz) + Timedelta(hours=hours)
    return local.dt.tz_localize(None).dt.normalize().dt.tz_localize("UTC")


def session_date(ts, sec_type: str = "STK"):
    """``session_day`` for one instant, as a ``datetime.date``."""
    from datetime import timezone
    from zoneinfo import ZoneInfo
    tz, hours = SESSION_RULES.get(sec_type or "STK", SESSION_RULES["STK"])
    if getattr(ts, "tzinfo", None) is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (ts.astimezone(ZoneInfo(tz)) + Timedelta(hours=hours)).date()


def session_day_sql(ts: str = "pb.timestamp", sec_type: str = "s.sec_type") -> str:
    """The same rule as ``session_day``, as a SQL expression giving a DATE."""
    cases = []
    for kind, (tz, hours) in SESSION_RULES.items():
        expr = f"({ts} AT TIME ZONE '{tz}')"
        if hours:
            expr = f"({expr} + INTERVAL '{hours} hours')"
        cases.append(f"WHEN '{kind}' THEN {expr}::date")
    default = f"({ts} AT TIME ZONE 'America/New_York')::date"
    return f"(CASE {sec_type} {' '.join(cases)} ELSE {default} END)"


def resample_ohlcv(df: DataFrame, rule: str, sec_type: str = None) -> DataFrame:
    """Resample hourly OHLCV bars to a coarser timeframe.

    Expects a DataFrame with a 'timestamp' column and OHLCV columns. May
    optionally carry a 'stock_id' column, which will be preserved on the
    output. Returns a DataFrame with the same column shape, resampled and
    with 'timestamp' restored as a column (not the index). Empty input
    returns the input unchanged.

    With ``sec_type``, bars are first labelled with their trading day
    (``session_day``), so a daily bar is one session and weekly/monthly bars
    group whole sessions (design cross-currency.md D7/D8). Without it, bins
    are UTC calendar periods, which is correct for regular-hours equities only.
    """
    if df.empty:
        return df

    has_stock_id = "stock_id" in df.columns
    stock_id_value = df["stock_id"].iloc[0] if has_stock_id else None

    if sec_type is not None:
        df = df.sort_values("timestamp")
        indexed = df.set_index(DatetimeIndex(session_day(df["timestamp"], sec_type)))
        indexed.index.name = "timestamp"
        indexed = indexed.drop(columns="timestamp")
    else:
        indexed = df.set_index("timestamp")
    resampled = indexed.resample(rule).agg(OHLCV_AGG)
    # Drop periods with no underlying data (weekends, holidays).
    resampled = resampled.dropna(subset=["open", "high", "low", "close"])
    resampled = resampled.reset_index()

    if has_stock_id and not resampled.empty:
        resampled.insert(0, "stock_id", stock_id_value)
    return resampled
