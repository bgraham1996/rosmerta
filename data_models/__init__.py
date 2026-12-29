"""Analysis layer over data already stored in PostgreSQL.

This module is read-only with respect to the database: it loads price,
dividend, and fundamental rows that the ``price_retrival`` fetchers have
already persisted, and computes statistics, growth, volume-by-price levels, and
indicators on top of them. It never writes to the DB — keep that boundary.

Two classes:

- ``Asset`` — a single ticker over a date range and timeframe. Heavily
  lazy-cached: each ``get_*`` method computes on first call, stores the result
  in a ``self._*_cache`` field, and returns the cache thereafter; the matching
  ``clear_*`` methods reset a cache.
- ``Market`` — a collection of ``Asset``s drawn from a watchlist
  (``watchlist_members``), used to build cross-sectional panels and
  market-wide statistics.

Dates are passed as ``'%Y-%m-%d %H:%M:%S'`` strings and treated as UTC.
"""

import logging

from pandas import DataFrame, cut, merge, to_datetime
from datetime import datetime as dt
from datetime import timezone
import numpy as np

from utils.bars import (
    RESAMPLE_RULES, TIMEFRAME_BAR_SIZE, VALID_TIMEFRAMES, bars_per_day, resample_ohlcv,
)
from data_models import futures
from price_retrival.ohlcv_store import read_bars, stored_bar_sizes

logger = logging.getLogger(__name__)


def _conn_and_indicator(a, b):
    """Accept ``(conn, indicator)`` or the legacy ``(indicator, conn)``."""
    from indicators import Indicator
    if isinstance(a, Indicator) and not isinstance(b, Indicator):
        return b, a
    return a, b


class Asset:
    """Price/fundamental analysis for a single ticker over a date window.

    Loads data already present in the DB and derives stats, growth, indicators,
    and volume-by-price levels. All heavy results are lazily computed and cached
    on ``self._*_cache`` fields; call the relevant ``clear_*`` method to force
    recomputation (e.g. after changing the underlying price cache).

    Args:
        conn: Open psycopg2 connection (used to resolve ``stock_id``/``name``).
        ticker: Stock symbol; must exist in the ``stocks`` table.
        start_date / end_date: UTC bounds as ``'%Y-%m-%d %H:%M:%S'`` strings.
        timeframe: which bars to analyse. Intraday/hourly tokens read the
            matching stored ``bar_size`` directly (read-what-you-ask) —
            ``'1min'``/``'minute'``, ``'5min'``, ``'15min'``, ``'30min'``,
            ``'hourly'``; calendar tokens ``'daily'``/``'weekly'``/``'monthly'``
            resample up from the hourly base via ``utils.bars``.

    Futures also have ``root``, ``exchange``, ``multiplier`` (money per point) and, for a single
    contract, ``expiry``; these are ``None`` for everything else. ``is_adjusted``
    is true for a continuous series: its older prices are rescaled at each roll,
    so use it for returns and indicators, and a contract for real price levels.

    Raises:
        ValueError: if ``ticker`` is not found in ``stocks``, if it is a futures
            root (``ES``), which has no prices of its own, or if ``timeframe``
            is not one of ``utils.bars.VALID_TIMEFRAMES``.
    """
    def __init__(self, conn, ticker, start_date, end_date, timeframe = 'hourly'):
        if timeframe not in VALID_TIMEFRAMES:
            raise ValueError(
                f"Invalid timeframe {timeframe!r}; "
                f"expected one of {sorted(VALID_TIMEFRAMES)}"
            )
        self.ticker = ticker
        self.timeframe = timeframe
        with conn.cursor() as cur:
            cur.execute(
                "SELECT stock_id, name, sec_type FROM stocks WHERE symbol = %s",
                (ticker,)
            )
            row = cur.fetchone()
        if row is None: 
            raise ValueError(f"No ticker for {ticker}")
        else:
            self.stock_id = row[0]
            self.name = row[1]
            # Trading-day rule for daily/weekly/monthly bars (utils.bars.SESSION_RULES).
            self.sec_type = row[2] if len(row) > 2 and row[2] else 'STK'
            if self.sec_type == 'FUTROOT':
                active = futures.active_contract(conn, ticker)
                raise ValueError(
                    f"{ticker} is a futures root, which has no prices of its own. Use "
                    f"{ticker}.c1 (the continuous series, with adjusted prices) or one contract"
                    + (f", such as {active}, the active one" if active else "")
                    + f" (`rosmerta futures list {ticker}` shows them)"
                )
            self.is_adjusted = self.sec_type == 'CONTFUT'
            terms = (futures.contract_terms(conn, self.stock_id)
                     if self.sec_type in ('FUT', 'CONTFUT') else {})
            self.root = terms.get('root')
            self.exchange = terms.get('exchange')
            self.expiry = terms.get('expiry')
            self.multiplier = terms.get('multiplier')
            self.start_date = start_date
            self.end_date = end_date
            self.asset_id = f"{ticker}-{start_date}-{end_date}-{timeframe}"
            self._prices_cache = None
            self._indicators = {}
            self._stats_cache = None
            self._dividends_cache = None
            self._net_income_cache = None
            self._dates_cache = None
            self._growth_cache = None
            self._levels_cache = None

    def get_prices(self, conn):
        """Load (and cache) OHLCV bars for this asset's window.

        Reads ``price_bars`` between ``start_date`` and ``end_date`` at the
        ``bar_size`` resolved from ``timeframe`` (read-what-you-ask):

        - intraday/hourly tokens (``TIMEFRAME_BAR_SIZE``) read that stored
          ``bar_size`` directly — no resampling;
        - calendar tokens (``daily``/``weekly``/``monthly``) read the hourly
          base and resample up via ``resample_ohlcv``.

        A requested size that was never fetched simply yields an empty frame
        (the layer never substitutes another granularity) and logs a warning
        naming the sizes that are stored. Returns the cached price DataFrame on
        later calls.
        """
        if self._prices_cache is None:
            start = dt.strptime(self.start_date, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            end = dt.strptime(self.end_date, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)

            # Resolve timeframe -> (base bar_size to read, resample rule or None).
            if self.timeframe in TIMEFRAME_BAR_SIZE:
                base_size, rule = TIMEFRAME_BAR_SIZE[self.timeframe], None
            elif self.timeframe in RESAMPLE_RULES:
                base_size, rule = '1 hour', RESAMPLE_RULES[self.timeframe]
            else:
                raise ValueError(f"None applicable timeframe aggregation applied to {self.asset_id}")

            rows = read_bars(conn, self.stock_id, bar_size=base_size, start=start, end=end)
            if not rows:
                self._warn_no_bars(conn, base_size)
            columns=['stock_id', 'timestamp', 'open', 'high', 'low', 'close', 'volume']
            data = DataFrame(rows, columns=columns)
            for col in ['open', 'close', 'high', 'low', 'volume']:
                data[col] = data[col].astype(float)
            # Normalise to tz-aware UTC datetimes. Without this an asset with no
            # bars in the window yields an *object*-typed empty 'timestamp'
            # column, and Market.get_panel's merge on 'timestamp' raises
            # (object vs datetime64[UTC]) for the whole market.
            data['timestamp'] = to_datetime(data['timestamp'], utc=True)

            self._prices_cache = (data if rule is None
                                  else resample_ohlcv(data, rule, sec_type=self.sec_type))
            return self._prices_cache
        else:
            return self._prices_cache

    def _warn_no_bars(self, conn, base_size):
        """Say why a load came back empty: no such size, or none in the window."""
        sizes = stored_bar_sizes(conn, self.stock_id)
        if base_size in sizes:
            why = f"none between {self.start_date} and {self.end_date}"
        else:
            why = f"stored sizes: {', '.join(sizes) if sizes else 'none'}"
        logger.warning("%s has no '%s' bars for timeframe %r (%s)",
                       self.ticker, base_size, self.timeframe, why)

    def get_dates(self):
        """Return (and cache) the list of bar timestamps.

        Requires ``get_prices`` to have been called first; raises ``ValueError``
        if no price cache exists.
        """
        if self._prices_cache is None:
            raise ValueError(f"No prices available for {self.asset_id}")
        if self._dates_cache is None:
            self._dates_cache = self._prices_cache['timestamp'].to_list()
        return self._dates_cache

    def get_growth(self):
        """Per-bar close-to-close percent change.

        Returns (and caches) a DataFrame of ``timestamp`` + ``period_pct_change``;
        later calls return the cached frame until ``clear_growth`` or
        ``clear_price_cache`` drops it. Requires ``get_prices`` to have been
        called first.
        """
        if self._prices_cache is None:
            raise ValueError(f"No prices available for {self.asset_id}")
        if self._growth_cache is None:
            data = self._prices_cache.copy()
            data['period_pct_change'] = data['close'].pct_change()
            data2 = DataFrame()
            data2['timestamp'] = data['timestamp']
            data2['period_pct_change'] = data['period_pct_change']
            self._growth_cache = data2
        return self._growth_cache

    def add_indicator(self, conn, indicator, source='close'):
        """Compute an ``Indicator`` over this asset and cache it by its key.

        ``conn`` comes first, as in every other ``Asset`` / ``Market`` method
        (``Market.add_indicators(conn, …)``); the old ``add_indicator(indicator,
        conn)`` order still works. ``source`` selects the input column(s) from
        the price frame (default ``'close'``). Returns the existing indicator if
        its key is already cached, otherwise computes and stores it. Look
        results up later with ``get_indicator``.
        """
        conn, indicator = _conn_and_indicator(conn, indicator)
        prices = self.get_prices(conn)
        if indicator.key in self._indicators:
            return self._indicators[indicator.key]
        input_data = prices[source]
        indicator.compute(input_data)
        self._indicators[indicator.key] = indicator
        return indicator

    def get_indicator(self, name, **params):
        """Return a previously added indicator by name + params, or ``None``."""
        key = (name, tuple(sorted(params.items())))
        return self._indicators.get(key)

    def clear_price_cache(self):
        """Drop the cached price frame and everything derived from it.

        Nulls ``_prices_cache`` and cascades to the caches computed off the
        price frame (dates, growth, levels, stats), so the next ``get_*`` call
        recomputes against freshly loaded bars instead of serving stale results
        aligned to the old frame. (The in-place ``avg_price`` column goes with
        the frame, so a re-fetch starts clean.)
        """
        self._prices_cache = None
        self.clear_dates()
        self.clear_growth()
        self.clear_levels()
        self.clear_stats()
        return True

    def clear_dates(self):
        """Drop the cached timestamp list so the next ``get_dates`` recomputes."""
        self._dates_cache = None
        return True

    def clear_growth(self):
        """Drop the cached growth frame so the next ``get_growth`` recomputes."""
        self._growth_cache = None
        return True

    def clear_levels(self):
        """Drop the cached price levels so the next ``get_price_levels`` recomputes."""
        self._levels_cache = None
        return True

    def calc_bar_avg_price(self):
        """Add an ``avg_price`` column = mean of OHLC per bar; return the Series."""
        if self._prices_cache is None:
            raise ValueError(f"No price data for {self.asset_id}")
        else:
            self._prices_cache['avg_price'] = (self._prices_cache['open'] + self._prices_cache['high'] + self._prices_cache['low'] + self._prices_cache['close']) / 4
            return self._prices_cache['avg_price']

    def asset_metadata(self):
        """Return a small dict identifying this asset (ticker/ids/timeframe), plus
        the contract terms for futures."""
        meta = {'ticker': self.ticker, 'stock_id': self.stock_id, 'asset_id': self.asset_id, 'timeframe': self.timeframe}
        if self.root is not None:
            meta.update(root=self.root, expiry=self.expiry, multiplier=self.multiplier,
                        is_adjusted=self.is_adjusted)
        return meta

    def get_stats(self):
        """Summary statistics over the close price for the window.

        Returns (and caches) a dict with high/low/range, mean/median/std,
        first/last, absolute and percentage total change, and range percent.
        Requires a price cache; raises ``ValueError`` otherwise.
        """
        if self._stats_cache is None:
            if self._prices_cache is None:
                raise ValueError(f"No price data for {self.asset_id}")
            else:
                high = max(self._prices_cache['close'])
                low = min(self._prices_cache['close'])
                total_range = high - low
                mean = float(self._prices_cache['close'].mean())
                median = float(self._prices_cache['close'].median())
                std = float(self._prices_cache['close'].std())
                first = self._prices_cache['close'].iloc[0]
                last = self._prices_cache['close'].iloc[-1]
                total_change = last - first
                range_pct = total_range/low *100
                total_change_pct = ((last/first)-1)*100
            stats = {'high': high, 'low': low, 'range': total_range,
                     'mean': mean, 'median': median, 'std': std,
                     'first': first, 'last': last, 'total_change': total_change,
                     'range_pct': range_pct, 'total_change_pct': total_change_pct}
            self._stats_cache = stats
            return stats
        else:
            return self._stats_cache
    
    def clear_stats(self):
        """Drop the cached stats dict so the next ``get_stats`` recomputes."""
        self._stats_cache = None
        return True

    def get_daily_closes(self):
        """Last close of each trading session (``utils.bars.session_day``) from the
        price cache, for any intraday or daily timeframe. Requires
        ``get_prices`` first."""
        if self._prices_cache is None:
            raise ValueError(f"No price data for {self.asset_id}")
        if self.timeframe in ('weekly', 'monthly'):
            raise ValueError(f"Daily closes need a daily or finer timeframe, not {self.timeframe!r}")
        from price_models.price_stats import daily_closes_from_bars
        # Daily bars already carry their trading day; only intraday ones need the rule.
        return daily_closes_from_bars(
            self._prices_cache, None if self.timeframe == 'daily' else self.sec_type)

    def get_price_stats(self, as_of=None):
        """Goals-oriented price stats (``price_stats.STAT_COLUMNS``) as a dict:
        52-week range, YTD, typical weekly/monthly moves, volatility,
        drawdowns, 20-day move distribution and trend. Not cached: it is
        cheap and depends on ``as_of``. Requires ``get_prices`` first."""
        from price_models.price_stats import stock_stats
        return stock_stats(self.get_daily_closes(), as_of=as_of, symbol=self.ticker)

    def get_dividends(self, conn):
        """Load (and cache) dividend rows whose ex-date falls in the window."""
        if self._dividends_cache is None:
            start = dt.strptime(self.start_date, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            end = dt.strptime(self.end_date, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT dividend_id, ex_date, pay_date, declaration_date, dividend_type, amount "
                    "FROM dividends "
                    "WHERE stock_id = %s AND ex_date >= %s AND ex_date <= %s",
                    (self.stock_id, start, end)
                )
                data = cur.fetchall()
            cols = ['dividend_id', 'ex_date', 'pay_date', 'declaration_date', 'dividend_type', 'amount']
            data = DataFrame(data, columns=cols)
            self._dividends_cache = data
            return data
        else:
            return self._dividends_cache

    def get_net_income(self, conn):
        """Load (and cache) net income by period_end from ``fundamentals``."""
        if self._net_income_cache is None:
            start = dt.strptime(self.start_date, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            end = dt.strptime(self.end_date, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT fundamental_id, period_end, net_income "
                    "FROM fundamentals "
                    "WHERE stock_id = %s AND period_end >= %s and period_end <= %s",
                    (self.stock_id, start, end)
                )
                data = cur.fetchall()
            cols = ['fundamental_id', 'period_end', 'net_income']
            data = DataFrame(data, columns = cols)
            self._net_income_cache = data
            return data
        else:
            return self._net_income_cache

    def get_price_levels(self, split = 1000):
        """Volume-by-price profile across ``split`` evenly spaced price bins.

        Bins each bar's ``avg_price`` between the min and max ``avg_price`` over
        the window, then aggregates ``volume`` (sum) and bar ``time`` (count)
        per bin, adding the bin midpoint ``price`` and a ``density``
        (volume * time) column. Computes ``avg_price`` first if needed. Binning
        over the ``avg_price`` range (rather than the close range) keeps every
        bar inside the edges, so no volume is dropped. Returns (and caches) the
        resulting DataFrame indexed by price interval.

        Logs a warning for a continuous futures series, whose adjusted prices
        aren't where the volume traded.
        """
        if self._levels_cache is None:
            if self._prices_cache is None:
                raise ValueError(f"No Price Data for {self.asset_id}")
            else:
                if self.is_adjusted:
                    logger.warning("%s prices are adjusted at each roll, so these levels are not "
                                   "prices that traded; use a single contract", self.ticker)
                if 'avg_price' not in self._prices_cache.columns:
                    self.calc_bar_avg_price()

                avg_price = self._prices_cache['avg_price']
                low = avg_price.min()
                high = avg_price.max()

                edges = np.linspace(low, high, split + 1)
                bins = cut(self._prices_cache['avg_price'], bins = edges, include_lowest = True)
                grouped = self._prices_cache.groupby(bins, observed = False)['volume'].agg(
                    volume = 'sum',
                    time = 'count'
                )
                grouped['price'] = [interval.mid for interval in grouped.index]
                grouped['density'] = grouped['volume'] * grouped['time']
                self._levels_cache = grouped
                return grouped
        else:
            return self._levels_cache
    
    def get_offset_growth(self, conn, days=20, mode='pct', column='close'):
        """Forward-looking gain ``days`` trading days after each bar.

        Wraps the ``days_offset_gain`` indicator with the bar-count lookahead
        matching this asset's timeframe, so e.g. ``days=30`` on hourly data
        looks 240 bars ahead. The raw material for questions like "how often is
        price within ±0.2% thirty days after investment".

        The per-day bar counts come from ``utils.bars.bars_per_day``: an 8-hour
        day for stocks (hence hourly=8, 1-min=480, ...), the exchange's session
        for futures (23 hours at CME) and 24 hours for FX. It is a bar count, so early closes
        and missing bars shift it slightly.

        Returns a DataFrame of ``timestamp`` + ``gain_{days}d`` — the
        fractional (``mode='pct'``) or absolute (``mode='abs'``) change in
        ``column`` — with NaN where the offset runs past the window. The
        underlying indicator is cached on the asset like any other
        (retrievable via ``get_indicator('days_offset_gain', ...)``).
        """
        # 'monthly' is intentionally absent: day-based offset-growth is not
        # meaningful on monthly bars (it falls under one bar), so it raises
        # "not supported" as it always has.
        per_day = bars_per_day(self.timeframe, self.sec_type, self.exchange)
        if per_day is None:
            raise ValueError(f"Offset growth not supported for timeframe '{self.timeframe}'")
        if int(days * per_day) < 1:
            raise ValueError(f"{days} days is under one {self.timeframe} bar — nothing to offset")

        from indicators import Indicator
        indicator = self.add_indicator(
            conn,
            Indicator('days_offset_gain', days_ahead=days, bars_per_day=per_day,
                      mode=mode, offset_column=column),
            source=['timestamp', column],
        )
        prices = self.get_prices(conn)
        result = DataFrame()
        result['timestamp'] = prices['timestamp']
        result[f'gain_{days}d'] = indicator.compute(prices[['timestamp', column]])
        return result

class Market:
    """A panel of ``Asset``s drawn from a named watchlist.

    Resolves the members of ``stock_list`` via ``watchlist_members`` at
    construction (storing ``{symbol: None}``), then builds the assets and
    cross-sectional views on demand. Typical workflow:

        market = Market(conn, start, end, stock_list='core')
        market.seed_assets(conn)       # build an Asset per symbol
        market.populate_assets(conn)   # load prices + growth into each
        market.get_panel(conn, 'close')        # symbol-by-timestamp matrix
        market.get_market_stats(conn, 'close') # avg/count/std across symbols

        market.add_indicators(conn, Indicator('ema', window=20))  # apply to all
        market.get_indicator_panel(conn, 'ema', window=20)        # its panel

    Panels and market stats are cached per field in ``self._panels_cache`` /
    ``self._market_stats``; ``remove_panel(field)`` invalidates a panel.
    Indicators applied across the market are recorded in ``self._indicators``
    ({key: source}) and their cross-sectional panels cached in
    ``self._indicator_panels`` (keyed by indicator ``key``).

    Args:
        conn: Open psycopg2 connection.
        start_date / end_date: UTC bounds as ``'%Y-%m-%d %H:%M:%S'`` strings.
        stock_list: Watchlist name in ``watchlist_members.list_name``.
        timeframe: Passed through to each ``Asset``.
    """
    #: Fields a panel / market-stat can be built for. ``avg_price`` is derived
    #: from OHLC on demand; the rest come straight off the price frame.
    PANEL_FIELDS = ('open', 'high', 'low', 'close', 'volume', 'avg_price')

    def __init__(self, conn, start_date, end_date, stock_list = 'core', timeframe = 'hourly'):
        self.timeframe = timeframe
        self.stock_list = stock_list
        self.start_date = start_date
        self.end_date = end_date
        self.assets = {}
        self.market_id = f"{stock_list}-{start_date}-{end_date}-{timeframe}"
        self._panels_cache = {field: None for field in self.PANEL_FIELDS}
        self._market_stats = {field: None for field in self.PANEL_FIELDS}
        # Indicators applied across every asset: {indicator key: source} plus a
        # per-key cache of the cross-sectional (timestamp x symbol) result panel.
        self._indicators = {}
        self._indicator_panels = {}


        with conn.cursor() as cur:
            cur.execute(
                "select s.symbol "
                "FROM watchlist_members wm "
                "JOIN stocks s ON s.stock_id = wm.stock_id "
                "WHERE wm.list_name = %s",
                (self.stock_list,)
            )
            symbol_list = cur.fetchall()
        symbol_list = [row[0] for row in symbol_list]
        for symbol in symbol_list:
            self.assets[symbol] = None

    def seed_assets(self, conn):
        """Instantiate an ``Asset`` for each watchlist symbol."""
        for symbol in list(self.assets.keys()):
            self.assets[symbol] = Asset(conn, symbol, self.start_date, self.end_date, self.timeframe)
        return True

    def populate_assets(self, conn):
        """Load prices and growth into every seeded asset."""
        for asset in self.assets.values():
            asset.get_prices(conn)
            asset.get_growth()
        return True

    def get_growth(self, conn, clear_price_cache = False):
        """Compute per-asset growth across the panel.

        Loads prices then growth for each asset. If ``clear_price_cache`` is
        True, drops each asset's price cache afterwards to save memory.
        """
        for asset in self.assets.values():
            asset.get_prices(conn)
            asset.get_growth()
            if clear_price_cache is True:
                asset.clear_price_cache()
        return True

    def get_panel(self, conn, field = 'close'):
        """Build a cross-sectional panel for one field.

        Returns (and caches per field) a DataFrame with a ``timestamp`` column
        and one column per symbol, holding that symbol's ``field`` value at each
        timestamp (outer-aligned on the union of all assets' dates, left-merged
        so missing bars are NaN). ``field`` must be one of
        open/high/low/close/volume/avg_price (``avg_price`` is derived per bar).
        """
        if field not in self.PANEL_FIELDS:
            raise ValueError(f"Invalid field: {field} for market object: {self.market_id}")
        if self._panels_cache[field] is None:
            dates = set()
            for symbol in self.assets:
                dates.update(self.assets[symbol].get_dates())
            panel = DataFrame({'timestamp': sorted(dates)})
            for symbol in self.assets:
                asset = self.assets[symbol]
                data = asset.get_prices(conn)
                if field == 'avg_price' and 'avg_price' not in data.columns:
                    asset.calc_bar_avg_price()
                data = data[['timestamp', field]].rename(columns={field: symbol})
                panel = merge(panel, data, on = 'timestamp', how = 'left')
            self._panels_cache[field] = panel
        return self._panels_cache[field]


    def remove_panel(self, field):
        """Invalidate the cached panel for ``field``."""
        self._panels_cache[field] = None
        return True

    def get_market_stats(self, conn, agg_option = 'close'):
        """Cross-sectional stats across symbols for one field.

        Reduces the ``agg_option`` panel to a per-timestamp summary of
        ``avg``/``count``/``std`` taken across the symbol columns, cached in
        ``self._market_stats[agg_option]``. The panel is built on demand if it
        has not been already. ``agg_option`` must be one of ``PANEL_FIELDS``.

        ``avg``/``count``/``std`` are all computed from the symbol columns
        alone: ``avg`` is the cross-sectional mean, ``count`` the number of
        symbols with a bar at that timestamp, ``std`` the cross-sectional
        standard deviation.
        """
        if agg_option not in self.PANEL_FIELDS:
            raise ValueError(f"Invalid field: {agg_option} for market object: {self.market_id}")
        if self._market_stats[agg_option] is None:
            panel = self.get_panel(conn, agg_option)
            symbols = [col for col in panel.columns if col != 'timestamp']
            values = panel[symbols]
            stats = DataFrame({'timestamp': panel['timestamp']})
            stats['avg'] = values.mean(axis=1)
            stats['count'] = values.count(axis=1)
            stats['std'] = values.std(axis=1)
            self._market_stats[agg_option] = stats
        return self._market_stats[agg_option]

    def get_stats_table(self, as_of=None):
        """One row of goals-oriented price stats per asset, with
        cross-sectional percentile ranks (``price_stats.stats_table``), and the
        watchlist breadth summary as ``table.attrs['breadth']``.

        Uses each asset's price cache (call ``populate_assets`` first); assets
        with no bars get an all-NaN row."""
        import pandas as pd
        from price_models.price_stats import breadth, stats_table
        closes = {sym: asset.get_daily_closes() for sym, asset in self.assets.items()
                  if asset is not None and asset._prices_cache is not None}
        panel = pd.DataFrame(closes)
        table = stats_table(panel, as_of=as_of)
        table.attrs['breadth'] = breadth(table)
        return table

    def add_indicators(self, conn, indicator, source='close'):
        """Apply an indicator to every asset in the market.

        ``indicator`` is an :class:`~indicators.Indicator` instance; each asset
        gets its own fresh copy with the same name + params (``Indicator.compute``
        caches its result on the instance, so a shared instance would give every
        asset the first asset's values). The indicator's ``key`` and the ``source``
        it was computed from are recorded on the market so the cross-sectional
        result can be assembled later via :meth:`get_indicator_panel`. Idempotent:
        re-adding the same key is a no-op per asset. Returns ``True``.
        """
        from indicators import Indicator
        conn, indicator = _conn_and_indicator(conn, indicator)
        if isinstance(indicator, str):
            raise TypeError("add_indicators takes an Indicator, e.g. "
                            f"Indicator({indicator!r}, window=9); for many parameter values "
                            "use add_indicator_family")
        for asset in self.assets.values():
            asset.add_indicator(
                conn, Indicator(indicator.name, **indicator.params), source=source
            )
        self._indicators[indicator.key] = source
        # A fresh application invalidates any previously built panel for this key.
        self._indicator_panels.pop(indicator.key, None)
        return True

    def add_indicator_family(self, conn, name, param, values, source='close', **fixed):
        """Apply one indicator for each value of one parameter, in one call.

        ``market.add_indicator_family(conn, 'ema', 'window', [9, 20, 50, 100, 200])``
        is five ``add_indicators`` calls. ``values`` is any iterable (a ``range``
        works); ``fixed`` holds the other parameters, the same for every member,
        e.g. ``bars_per_day=8``. Every ``Indicator`` is built (and validated)
        before any is computed, so a misspelt parameter fails before the slow
        part. Returns the list of ``Indicator`` objects, in ``values`` order;
        read each back with ``get_indicator_panel(conn, name, **{param: v,
        **fixed})``.
        """
        from indicators import Indicator
        if param in fixed:
            raise TypeError(f"{param!r} is the varying parameter; don't also pass it in fixed")
        family = [Indicator(name, **{param: v, **fixed}) for v in values]
        for ind in family:
            self.add_indicators(conn, ind, source=source)
        return family

    def add_indicator_range(self, conn, name, param, start, stop, step=1, source='close',
                            **fixed):
        """``add_indicator_family`` over ``range(start, stop, step)``, e.g.
        ``add_indicator_range(conn, 'days_offset_gain', 'days_ahead', 5, 101, 5,
        source=['timestamp', 'close'], bars_per_day=8)``."""
        return self.add_indicator_family(conn, name, param, range(start, stop, step),
                                         source=source, **fixed)

    def get_indicator_panel(self, conn, name, source=None, **params):
        """Cross-sectional panel (timestamp x symbol) for one indicator.

        Mirrors :meth:`get_panel`, but the per-symbol column holds an indicator's
        values instead of a raw price field. If the indicator was not already
        applied via :meth:`add_indicators`, it is added on demand (using
        ``source`` if given, else defaulting to ``'close'``). Only indicators that
        return a single Series are supported — multi-column indicators (e.g.
        ``bollinger``) raise ``ValueError``. Cached per indicator ``key``.

        Values are aligned to each asset's own bar timestamps and outer-joined on
        the union of all timestamps, so a symbol with no bar at a timestamp (or a
        warm-up NaN) is ``NaN`` there.
        """
        from indicators import Indicator
        key = (name, tuple(sorted(params.items())))
        if key in self._indicator_panels:
            return self._indicator_panels[key]

        resolved_source = self._indicators.get(key, source if source is not None else 'close')

        dates = set()
        for asset in self.assets.values():
            asset.get_prices(conn)
            dates.update(asset.get_dates())
        panel = DataFrame({'timestamp': sorted(dates)})

        for symbol, asset in self.assets.items():
            indicator = asset.get_indicator(name, **params)
            if indicator is None:
                indicator = asset.add_indicator(
                    conn, Indicator(name, **params), source=resolved_source
                )
            result = indicator._result
            if isinstance(result, DataFrame):
                raise ValueError(
                    f"Indicator '{name}' returns multiple columns; "
                    "get_indicator_panel only supports single-Series indicators"
                )
            prices = asset.get_prices(conn)
            column = DataFrame({'timestamp': prices['timestamp'], symbol: result})
            panel = merge(panel, column, on='timestamp', how='left')

        self._indicators.setdefault(key, resolved_source)
        self._indicator_panels[key] = panel
        return panel



