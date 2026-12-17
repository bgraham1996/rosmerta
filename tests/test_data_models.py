"""Unit tests for the analysis layer (``data_models.Asset`` / ``Market``).

These exercise the *computation* in ``Asset``/``Market`` against the in-memory
``FakeConnection`` from ``conftest.py`` — no live PostgreSQL required. The
fetcher modules are out of scope here; this layer only reads and analyses.
"""

import math

import pandas as pd
import pytest

from data_models import Asset, Market


# --- Asset construction & price loading ------------------------------------


def test_unknown_ticker_raises(conn, date_bounds):
    start, end = date_bounds
    with pytest.raises(ValueError, match="No ticker for"):
        Asset(conn, "NOPE", start, end)


def test_asset_metadata(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    meta = a.asset_metadata()
    assert meta["ticker"] == "ACME"
    assert meta["stock_id"] == 1
    assert meta["timeframe"] == "hourly"
    assert meta["asset_id"] == f"ACME-{start}-{end}-hourly"


def test_get_prices_loads_and_caches(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    prices = a.get_prices(conn)
    assert len(prices) == 5
    assert list(prices.columns) == [
        "stock_id", "timestamp", "open", "high", "low", "close", "volume",
    ]
    # numeric columns coerced to float
    for col in ["open", "high", "low", "close", "volume"]:
        assert prices[col].dtype == float
    # returns the same cached object on a second call
    assert a.get_prices(conn) is prices


# --- Bar size in the analysis layer (read-what-you-ask) --------------------


def test_invalid_timeframe_rejected(conn, date_bounds):
    start, end = date_bounds
    with pytest.raises(ValueError, match="Invalid timeframe"):
        Asset(conn, "ACME", start, end, timeframe="2min")


def test_reads_requested_bar_size_directly(db, conn, date_bounds, utc):
    # One stock holding BOTH hourly and 5-minute bars at the same instants;
    # each timeframe must read only its own granularity — no cross-contamination.
    start, end = date_bounds
    db.stocks["MIX"] = (9, "Mixed")
    db.prices[9] = [  # (stock_id, ts, bar_size, o, h, l, c, v)
        (9, utc(2024, 1, 2, 9),  "1 hour", 10.0, 11.0, 9.5, 100.0, 1000),
        (9, utc(2024, 1, 2, 10), "1 hour", 10.5, 12.0, 10.0, 101.0, 1200),
        (9, utc(2024, 1, 2, 9),  "5 mins", 20.0, 21.0, 19.0, 500.0, 50),
        (9, utc(2024, 1, 2, 10), "5 mins", 20.5, 22.0, 20.0, 501.0, 60),
    ]
    five = Asset(conn, "MIX", start, end, timeframe="5min").get_prices(conn)
    hourly = Asset(conn, "MIX", start, end, timeframe="hourly").get_prices(conn)
    assert list(five["close"]) == [500.0, 501.0]
    assert list(hourly["close"]) == [100.0, 101.0]


def test_unstored_bar_size_yields_empty(conn, date_bounds):
    # ACME has only hourly bars; asking for 15-min returns an empty frame —
    # the layer never silently substitutes another size.
    start, end = date_bounds
    prices = Asset(conn, "ACME", start, end, timeframe="15min").get_prices(conn)
    assert prices.empty
    assert list(prices.columns) == [
        "stock_id", "timestamp", "open", "high", "low", "close", "volume",
    ]


def test_daily_resamples_from_hourly_base(conn, date_bounds):
    # Calendar frames still read the hourly base and resample up (unchanged).
    start, end = date_bounds
    daily = Asset(conn, "ACME", start, end, timeframe="daily").get_prices(conn)
    assert len(daily) == 1  # 5 hourly bars on 2024-01-02 -> one business day
    assert daily["open"].iloc[0] == 10.0    # first hourly open
    assert daily["close"].iloc[0] == 12.5   # last hourly close
    assert daily["volume"].iloc[0] == 1000.0  # 100+200+150+300+250


def test_get_dates_requires_prices(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    with pytest.raises(ValueError, match="No prices available"):
        a.get_dates()
    a.get_prices(conn)
    assert len(a.get_dates()) == 5


# --- Asset computations -----------------------------------------------------


def test_get_stats(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    a.get_prices(conn)
    stats = a.get_stats()
    closes = [10.5, 11.0, 10.8, 11.2, 12.5]
    assert stats["high"] == max(closes)
    assert stats["low"] == min(closes)
    assert stats["range"] == max(closes) - min(closes)
    assert stats["first"] == closes[0]
    assert stats["last"] == closes[-1]
    assert stats["total_change"] == pytest.approx(closes[-1] - closes[0])
    assert stats["total_change_pct"] == pytest.approx((closes[-1] / closes[0] - 1) * 100)
    # cached
    assert a.get_stats() is stats


def test_clear_stats_recomputes(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    a.get_prices(conn)
    first = a.get_stats()
    assert a.clear_stats() is True
    assert a._stats_cache is None
    assert a.get_stats() is not first


def test_calc_bar_avg_price(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    a.get_prices(conn)
    avg = a.calc_bar_avg_price()
    first = (10.0 + 11.0 + 9.5 + 10.5) / 4
    assert avg.iloc[0] == pytest.approx(first)
    assert "avg_price" in a._prices_cache.columns


def test_get_growth(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    a.get_prices(conn)
    growth = a.get_growth()
    assert list(growth.columns) == ["timestamp", "period_pct_change"]
    assert math.isnan(growth["period_pct_change"].iloc[0])
    assert growth["period_pct_change"].iloc[1] == pytest.approx(11.0 / 10.5 - 1)


def test_get_growth_is_cached_until_cleared(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    a.get_prices(conn)
    first = a.get_growth()
    assert a.get_growth() is first          # second call reuses the cache
    a.clear_growth()
    again = a.get_growth()
    assert again is not first               # recomputed after clear_growth
    pd.testing.assert_frame_equal(again, first)
    a.clear_price_cache()
    assert a._growth_cache is None          # cascades from the price cache
    a.get_prices(conn)
    assert a.get_growth() is not again


def test_get_growth_requires_prices(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    with pytest.raises(ValueError, match="No prices available"):
        a.get_growth()


def test_get_price_levels(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    a.get_prices(conn)
    levels = a.get_price_levels(split=4)
    assert {"volume", "time", "price", "density"} <= set(levels.columns)
    # Bins are built over the avg_price min/max (the same series being binned),
    # so every bar lands in a bin — all 5 bars and their full volume are counted.
    assert levels["time"].sum() == 5
    assert levels["volume"].sum() == pytest.approx(1000.0)
    assert (levels["density"] == levels["volume"] * levels["time"]).all()


# --- Indicator integration via Asset ---------------------------------------


def test_add_and_get_indicator(conn, date_bounds):
    from indicators import Indicator

    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    sma = Indicator("sma", window=3)
    returned = a.add_indicator(sma, conn)
    assert returned is sma
    assert sma._result is not None
    # adding the same key again returns the cached indicator, not a new compute
    again = a.add_indicator(Indicator("sma", window=3), conn)
    assert again is sma
    assert a.get_indicator("sma", window=3) is sma
    assert a.get_indicator("sma", window=99) is None


def test_add_indicator_multi_column_source(conn, date_bounds):
    from indicators import Indicator

    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    obv = Indicator("obv")
    a.add_indicator(obv, conn, source=["close", "volume"])
    assert obv._result is not None
    assert len(obv._result) == 5


def test_get_offset_growth_hourly(db, utc, date_bounds):
    start, end = date_bounds
    # Ten hourly bars with close = 1..10; hourly maps days=1 to 8 bars ahead.
    db.prices[1] = [
        (1, utc(2024, 1, 2, 9 + i), float(i + 1), float(i + 1),
         float(i + 1), float(i + 1), 100.0)
        for i in range(10)
    ]
    conn = db.conn()
    a = Asset(conn, "ACME", start, end)
    growth = a.get_offset_growth(conn, days=1)
    assert list(growth.columns) == ["timestamp", "gain_1d"]
    assert growth["gain_1d"].iloc[0] == pytest.approx(8.0)  # (9 - 1) / 1
    assert growth["gain_1d"].iloc[1] == pytest.approx(4.0)  # (10 - 2) / 2
    assert growth["gain_1d"].iloc[2:].isna().all()
    # cached on the asset like any other indicator
    assert a.get_indicator(
        "days_offset_gain", days_ahead=1, bars_per_day=8,
        mode="pct", offset_column="close",
    ) is not None


def test_get_offset_growth_unsupported_timeframe(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end, timeframe="monthly")
    with pytest.raises(ValueError, match="not supported"):
        a.get_offset_growth(conn)


def test_get_offset_growth_under_one_bar(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end, timeframe="weekly")
    with pytest.raises(ValueError, match="under one"):
        a.get_offset_growth(conn, days=4)  # 4 days < one weekly bar


# --- Market ----------------------------------------------------------------


@pytest.fixture
def market_db(db, utc):
    """Extend the shared fake DB with a second stock and a watchlist."""
    db.stocks["BETA"] = (2, "Beta Inc")
    db.prices[2] = [
        (2, utc(2024, 1, 2, 9), 20.0, 21.0, 19.0, 20.5, 400.0),
        (2, utc(2024, 1, 2, 10), 20.5, 22.0, 20.0, 21.0, 500.0),
        (2, utc(2024, 1, 2, 11), 21.0, 21.5, 20.5, 20.8, 350.0),
    ]
    db.watchlists["core"] = ["ACME", "BETA"]
    return db


def test_market_reads_watchlist(market_db, date_bounds):
    start, end = date_bounds
    m = Market(market_db.conn(), start, end, stock_list="core")
    assert set(m.assets.keys()) == {"ACME", "BETA"}
    assert all(v is None for v in m.assets.values())


def test_market_seed_and_populate(market_db, date_bounds):
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    assert m.seed_assets(conn) is True
    assert all(isinstance(v, Asset) for v in m.assets.values())
    assert m.populate_assets(conn) is True
    # every asset now has its prices and growth cached
    for asset in m.assets.values():
        assert asset._prices_cache is not None
        assert asset._growth_cache is not None


def test_market_get_panel(market_db, date_bounds):
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)  # get_panel needs prices loaded (it reads get_dates)
    panel = m.get_panel(conn, "close")
    assert "timestamp" in panel.columns
    assert {"ACME", "BETA"} <= set(panel.columns)
    # union of all timestamps (ACME has 5 bars, BETA has 3, sharing 3) → 5 rows
    assert len(panel) == 5
    # BETA has no bars for the later ACME timestamps → NaN there
    assert panel["BETA"].isna().sum() == 2
    # cached per field
    assert m.get_panel(conn, "close") is panel


def test_market_get_panel_with_member_without_bars(market_db, date_bounds):
    """A watchlist member with no bars in the window must not break the panel.

    Regression (found by the 2026-11-12 sanity check against prod): AAL/ABB had
    no bars in the window, Asset.get_prices returned an empty frame with an
    *object* 'timestamp', and get_panel's merge raised object-vs-datetime64 for
    the whole market. The empty member should simply be an all-NaN column.
    """
    market_db.stocks["EMPTY"] = (3, "No Bars Ltd")   # no db.prices entry at all
    market_db.watchlists["core"] = ["ACME", "BETA", "EMPTY"]
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)

    empty = m.assets["EMPTY"].get_prices(conn)
    assert empty.empty
    assert str(empty["timestamp"].dtype).startswith("datetime64")

    panel = m.get_panel(conn, "close")
    assert len(panel) == 5
    assert panel["EMPTY"].isna().all()
    stats = m.get_market_stats(conn, "close")
    assert (stats["count"].dropna() <= 2).all()   # EMPTY never counts


def test_market_get_panel_avg_price(market_db, date_bounds):
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)
    # avg_price is derived per bar on demand — the panel must build without a
    # pre-existing avg_price column on the price frames.
    panel = m.get_panel(conn, "avg_price")
    assert {"ACME", "BETA"} <= set(panel.columns)
    # ACME bar 0: mean(10.0, 11.0, 9.5, 10.5) = 10.25
    assert panel["ACME"].iloc[0] == pytest.approx((10.0 + 11.0 + 9.5 + 10.5) / 4)


def test_market_get_panel_invalid_field(market_db, date_bounds):
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    with pytest.raises(ValueError, match="Invalid field"):
        m.get_panel(conn, "not_a_field")


def test_market_get_market_stats(market_db, date_bounds):
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)
    m.get_panel(conn, "close")
    stats = m.get_market_stats(conn, agg_option="close")
    assert list(stats.columns) == ["timestamp", "avg", "count", "std"]
    # `avg` is the cross-sectional mean over the symbol columns:
    # ACME=10.5, BETA=20.5 → 15.5 at the first timestamp.
    assert stats["avg"].iloc[0] == pytest.approx((10.5 + 20.5) / 2)
    # `count`/`std` are computed from the symbol columns alone (avg/std are no
    # longer polluted by the appended avg column). The first timestamp has both
    # symbols present → 2; the last two timestamps have only ACME → 1.
    assert stats["count"].iloc[0] == 2
    assert stats["count"].iloc[-1] == 1
    # cross-sectional std at the first timestamp, over {10.5, 20.5}
    assert stats["std"].iloc[0] == pytest.approx(pd.Series([10.5, 20.5]).std())
    # cached per field
    assert m.get_market_stats(conn, agg_option="close") is stats


# --- Market indicators -----------------------------------------------------


def test_market_add_indicators(market_db, date_bounds):
    from indicators import Indicator

    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)

    assert m.add_indicators(conn, Indicator("sma", window=3)) is True
    # recorded on the market keyed by the indicator's identity
    assert ("sma", (("window", 3),)) in m._indicators
    # every asset got the indicator, and each got its OWN instance (a shared
    # instance would leak the first asset's cached values to the rest)
    acme_ind = m.assets["ACME"].get_indicator("sma", window=3)
    beta_ind = m.assets["BETA"].get_indicator("sma", window=3)
    assert acme_ind is not None and beta_ind is not None
    assert acme_ind is not beta_ind


def test_market_get_indicator_panel(market_db, date_bounds):
    from indicators import Indicator

    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)
    m.add_indicators(conn, Indicator("sma", window=3))

    panel = m.get_indicator_panel(conn, "sma", window=3)
    assert "timestamp" in panel.columns
    assert {"ACME", "BETA"} <= set(panel.columns)
    # union of all timestamps (ACME 5 bars, BETA 3) → 5 rows
    assert len(panel) == 5
    # SMA(3) warm-up: first two rows NaN for both symbols
    assert panel["ACME"].iloc[:2].isna().all()
    # ACME closes 10.5,11.0,10.8 → mean 10.7667 at the 3rd bar
    assert panel["ACME"].iloc[2] == pytest.approx((10.5 + 11.0 + 10.8) / 3)
    assert panel["ACME"].iloc[4] == pytest.approx((10.8 + 11.2 + 12.5) / 3)
    # BETA has its SMA at the 3rd (last) bar, then NaN where it has no bars
    assert panel["BETA"].iloc[2] == pytest.approx((20.5 + 21.0 + 20.8) / 3)
    assert panel["BETA"].iloc[3:].isna().all()
    # cached per indicator key
    assert m.get_indicator_panel(conn, "sma", window=3) is panel


def test_market_get_indicator_panel_auto_adds(market_db, date_bounds):
    # get_indicator_panel works even if add_indicators was never called — it
    # applies the indicator on demand.
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)

    panel = m.get_indicator_panel(conn, "ema", window=2)
    assert {"ACME", "BETA"} <= set(panel.columns)
    assert len(panel) == 5
    # ema(span=2) seeds on the first bar → ACME's first value is its first close
    assert panel["ACME"].iloc[0] == pytest.approx(10.5)


def test_market_get_indicator_panel_multicolumn_raises(market_db, date_bounds):
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)
    with pytest.raises(ValueError, match="multiple columns"):
        m.get_indicator_panel(conn, "bollinger", window=2)
