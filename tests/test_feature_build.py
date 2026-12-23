"""Feature data and builder (``features/data.py``, ``features/build.py``).

The main test is point-in-time: build on the full history and again on the
history cut at *t*; every value up to *t* must be the same. It runs over every
bridgeable indicator and every feature in a registered set. DB-free."""
import numpy as np
import pandas as pd
import pytest

import indicators
from features import Feature, FeatureData, FeatureSet, UniverseSource, build, feature, list_features, list_sets
from features import data as fdata
from features import registry
from feature_sources import long_source
from price_models import market_comparison as mc

HOLIDAY = pd.Timestamp("2023-04-07")        # Good Friday: a week with no Friday bar
GAP = pd.Timestamp("2023-05-10")            # B alone misses this Wednesday
CUTS = ["2023-03-15", "2023-04-07", "2023-06-30"]   # mid-week, holiday Friday, month end


def make_source(days=130, with_hourly=True):
    dates = pd.bdate_range("2023-01-02", periods=days).drop(HOLIDAY)
    rng = np.random.default_rng(7)
    bars = []
    for i, sym in enumerate(["A", "B", "C", "D"]):
        close = 50 * (i + 1) * np.exp(np.cumsum(rng.normal(0, 0.02, (len(dates), 3)).ravel()))
        for j, c in enumerate(close):
            day = dates[j // 3]
            if (sym == "B" and day == GAP) or (sym == "D" and day < pd.Timestamp("2023-02-15")):
                continue
            t = day.tz_localize("UTC") + pd.Timedelta(hours=15 + j % 3)
            bars.append((sym, t, c * 0.995, c * 1.01, c * 0.98, c, 1000.0 + j))
    hourly = pd.DataFrame(bars, columns=["symbol", "time", *fdata.FIELDS])
    daily = (hourly.assign(time=hourly["time"].dt.tz_localize(None).dt.normalize())
             .groupby(["symbol", "time"], as_index=False)
             .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}))
    closes = daily.rename(columns={"time": "date"})[["symbol", "date", "close"]]
    spy = pd.DataFrame({"symbol": "SPY", "date": dates, "close": 400 + np.arange(len(dates)) * 1.0})
    ends = pd.to_datetime(["2022-09-30", "2022-12-31", "2023-03-31"])
    fundamentals = pd.DataFrame([(s, e, "Q3", 10.0 * (k + 1), 5e6)
                                 for s in "ABCD" for k, e in enumerate(ends)],
                                columns=["symbol", "period_end", "period_type", "revenue",
                                         "shares_outstanding"])
    comparison = mc.ComparisonData(
        list_name="core", members=pd.DataFrame({"symbol": list("ABCD")}), closes=closes,
        benchmark_closes=spy, fundamentals=fundamentals,
        tags=pd.DataFrame([(s, "sector", "tech") for s in "ABCD"],
                          columns=["symbol", "category", "tag"]))
    return UniverseSource(comparison, lambda: fdata.ohlcv_panels(daily),
                          (lambda: fdata.ohlcv_panels(hourly, utc=True)) if with_hourly else None)


@pytest.fixture(scope="module")
def source():
    return make_source()


@pytest.fixture
def toys(monkeypatch):
    """Toy features, honest and peeking, and no registered sets."""
    monkeypatch.setattr(registry, "_FEATURES", {})
    monkeypatch.setattr(registry, "_SETS", {})

    @feature("ret")
    def ret(close, days):
        return close.pct_change(days)

    @feature("level")
    def level(close):
        return close

    @feature("excess", scope="panel")
    def excess(close, days):
        r = close.pct_change(days, fill_method=None)
        return r.sub(r.mean(axis=1), axis=0)

    @feature("over_spy", inputs=("close", "benchmarks"), scope="panel")
    def over_spy(close, benchmarks):
        return close.div(benchmarks["SPY"].reindex(close.index), axis=0)

    @feature("rev", inputs=("close", "fundamentals"), scope="panel")
    def rev(close, fundamentals):
        return mc.asof_panel(fundamentals, "revenue", close.index, close.columns)[0]

    # The ways a feature can peek
    @feature("peek_shift")
    def peek_shift(close):
        return close.shift(-1)

    @feature("peek_scale")
    def peek_scale(close):
        return (close - close.mean()) / close.std()

    @feature("peek_filing", inputs=("close", "fundamentals"), scope="panel")
    def peek_filing(close, fundamentals):
        early = fundamentals.assign(known_from=fundamentals["period_end"])
        return mc.asof_panel(early, "revenue", close.index, close.columns)[0]


def assert_point_in_time(features, source, cuts=CUTS):
    for rows in ("daily", "weekly"):
        fs = FeatureSet(features, rows=rows)
        full, _ = build(None, fs, source=source)
        for t in cuts:
            cut, _ = build(None, fs, source=source.cut(t))
            past = full[full.index.get_level_values("date") <= pd.Timestamp(t)]
            assert len(cut) > 0
            pd.testing.assert_frame_equal(cut, past, check_exact=False, rtol=1e-9)


# ------------------------------------------------------------- point in time
def bridged(timeframe):
    out = []
    for name in sorted(indicators._REGISTRY):
        info = indicators.indicator_info(name)
        if info.lookahead:
            continue
        needs = "window" in indicators.indicator_params(name)
        out += [Feature.indicator(name, timeframe, column=c, **({"window": 5} if needs else {}))
                for c in info.outputs or (None,)]
    return out


@pytest.mark.parametrize("timeframe", registry.TIMEFRAMES)
def test_every_bridged_indicator_is_point_in_time(source, timeframe):
    assert_point_in_time(bridged(timeframe), source)


def test_every_registered_feature_is_point_in_time():
    """Covers new features by itself: each must be in some registered set."""
    specs = {f for s in list_sets() for f in s}
    missing = {d.name for d in list_features()} - {f.name for f in specs if not f.is_indicator}
    assert not missing, f"not in any registered set, so not checked: {sorted(missing)}"
    source, last_cut = long_source(), "2023-05-17"
    # A feature with no values yet would pass without being tested
    early, _ = build(None, FeatureSet(specs), source=source.cut(last_cut))
    assert not [k for k in early if early[k].isna().all()]
    assert_point_in_time(sorted(specs, key=lambda f: f.key), source,
                         cuts=["2022-10-05", "2023-02-28", last_cut])


def test_honest_toy_features_pass(source, toys):
    assert_point_in_time(
        [Feature("ret", tf, days=2) for tf in registry.TIMEFRAMES]
        + [Feature("excess", "weekly", days=1).rank(), Feature("excess", "daily", days=5).zscore(),
           Feature("over_spy", "daily"), Feature("over_spy", "weekly"), Feature("rev", "daily"),
           Feature("rev", "monthly")], source)


@pytest.mark.parametrize("name", ["peek_shift", "peek_scale", "peek_filing"])
def test_the_check_catches_peeking(source, toys, name):
    with pytest.raises(AssertionError):
        assert_point_in_time([Feature(name, "daily")], source)


# ----------------------------------------------------------------- alignment
def test_weekly_feature_on_daily_rows_uses_completed_weeks(source, toys):
    f = Feature("level", "weekly")
    m, _ = build(None, FeatureSet.of(f, Feature("level", "daily")), source=source)
    a = m.xs("A", level="symbol")
    weekly, daily = a[f.key], a["level()@daily"]
    # Mon-Thu carry the previous Friday's close; Friday has its own
    for day in pd.bdate_range("2023-03-13", "2023-03-16"):
        assert weekly[day] == daily[pd.Timestamp("2023-03-10")]
    assert weekly[pd.Timestamp("2023-03-17")] == daily[pd.Timestamp("2023-03-17")]
    # No bar on Good Friday: that week shows from the next session
    assert weekly[pd.Timestamp("2023-04-06")] == daily[pd.Timestamp("2023-03-31")]
    assert weekly[pd.Timestamp("2023-04-10")] == daily[pd.Timestamp("2023-04-06")]
    assert weekly.iloc[:4].isna().all()     # nothing completed yet


def test_running_week_is_not_a_bar(source, toys):
    cut = source.cut("2023-03-15")          # a Wednesday
    assert FeatureData(cut, "weekly").close.index.max() == pd.Timestamp("2023-03-10")
    assert FeatureData(cut, "monthly").close.index.max() == pd.Timestamp("2023-02-28")
    # an as_of past the data doesn't complete the last period either
    assert source.cut("2030-01-01").end == source.end


def test_hourly_feature_on_daily_rows_is_the_last_bar_of_the_day(source, toys):
    m, _ = build(None, FeatureSet.of(Feature("level", "hourly"), Feature("level", "daily")),
                 source=source)
    pd.testing.assert_series_equal(m["level()@hourly"], m["level()@daily"], check_names=False)


def test_weekly_and_monthly_bars_follow_ohlcv_conventions(source):
    day, week = FeatureData(source, "daily").ohlcv, FeatureData(source, "weekly").ohlcv
    span = slice("2023-03-13", "2023-03-17")
    fri = pd.Timestamp("2023-03-17")
    want = {"open": day["open"].loc[span].iloc[0], "high": day["high"].loc[span].max(),
            "low": day["low"].loc[span].min(), "close": day["close"].loc[span].iloc[-1],
            "volume": day["volume"].loc[span].sum()}
    for field, expected in want.items():
        pd.testing.assert_series_equal(week[field].loc[fri], expected, check_names=False)
    # D hasn't listed: missing, not zero volume
    assert np.isnan(week["volume"].loc["2023-01-13", "D"])


# ------------------------------------------------------------ rows and values
def test_rows_are_the_days_each_stock_traded(source, toys):
    m, _ = build(None, FeatureSet.of(Feature("ret", "daily", days=1)), source=source)
    assert (GAP, "A") in m.index and (GAP, "B") not in m.index
    assert m.loc[(slice(None), "D"), :].index[0][0] == pd.Timestamp("2023-02-15")
    # one stock's missing day doesn't blank its next return: it counts its own bars
    b = source.comparison.prices["B"]
    assert m.loc[(pd.Timestamp("2023-05-11"), "B")].iloc[0] == pytest.approx(
        b["2023-05-11"] / b["2023-05-09"] - 1)


def test_filing_lag_decides_when_fundamentals_appear(source, toys):
    m, _ = build(None, FeatureSet.of(Feature("rev", "daily")), source=source)
    rev = m["rev()@daily"].xs("A", level="symbol")
    assert rev["2023-05-12"] == 20.0        # Q1 ended 31 Mar, public 45 days on
    assert rev["2023-05-15"] == 30.0


def test_as_of_start_and_min_coverage_trim_rows_only(source, toys):
    fs = FeatureSet.family("ret", "daily", days=[1, 20])
    full, _ = build(None, fs, source=source)
    part, _ = build(None, fs, source=source, start="2023-03-01", as_of="2023-04-14")
    dates = part.index.get_level_values("date")
    assert (dates.min(), dates.max()) == (pd.Timestamp("2023-03-01"), pd.Timestamp("2023-04-14"))
    pd.testing.assert_frame_equal(part, full.loc[part.index])      # warmed up before start
    trimmed, _ = build(None, fs, source=source, min_coverage=1.0)
    pd.testing.assert_frame_equal(trimmed, full.dropna())


def test_coverage_and_infinite_values(source, toys):
    @feature("over_zero")
    def over_zero(close):
        return close / 0.0

    m, cov = build(None, FeatureSet.of(Feature("over_zero", "daily"),
                                       Feature("ret", "daily", days=1)), source=source)
    assert m["over_zero()@daily"].isna().all()
    assert cov.loc["over_zero()@daily", "all"] == 0
    n = (m.index.get_level_values("symbol") == "A").sum()
    assert cov.loc["ret(days=1)@daily", "A"] == pytest.approx((n - 1) / n)
    assert list(cov.columns) == ["all", "A", "B", "C", "D"]


def test_misaligned_results_are_refused(source, toys):
    @feature("short")
    def short(close):
        return close.iloc[1:]

    @feature("scalar", scope="panel")
    def scalar(close):
        return close.mean()

    with pytest.raises(ValueError, match="value for each bar"):
        build(None, FeatureSet.of(Feature("short", "daily")), source=source)
    with pytest.raises(TypeError, match="not DataFrame"):
        build(None, FeatureSet.of(Feature("scalar", "daily")), source=source)


# ------------------------------------------------------------------- loading
def test_only_what_a_set_needs_is_loaded(toys):
    s = make_source()
    s._load_daily = s._load_hourly = lambda: pytest.fail("loaded bars nobody asked for")
    build(None, FeatureSet.of(Feature("ret", "daily", days=5), Feature("ret", "weekly", days=1)),
          source=s, as_of="2023-04-03")


def test_load_source_puts_shares_on_todays_split_basis_before_any_cut(monkeypatch, toys):
    base = make_source().comparison
    f = base.fundamentals
    f.loc[(f["symbol"] == "A") & (f["period_end"] < "2023-03-31"), "shares_outstanding"] = 5e5
    f.loc[f["symbol"] == "A", "shares_outstanding"] *= 10       # 10:1 split in Q1 2023
    asked = {}
    monkeypatch.setattr("price_models.valuation_score.load_universe",
                        lambda conn, lists: asked.setdefault("lists", lists) and base)
    source = fdata.load_source(None, "core + holdings")
    assert asked["lists"] == ["core", "holdings"]
    early = source.cut("2023-03-01").fundamentals               # before the split was filed
    assert set(early.loc[early["symbol"] == "A", "shares_outstanding"]) == {5e7}


def test_empty_universe_and_set_are_errors(monkeypatch, source, toys):
    empty = mc.ComparisonData("x", *(pd.DataFrame({"symbol": []}) for _ in range(5)))
    monkeypatch.setattr("price_models.valuation_score.load_universe", lambda conn, lists: empty)
    with pytest.raises(ValueError, match="no stocks"):
        fdata.load_source(None, "typo")
    with pytest.raises(ValueError, match="empty"):
        build(None, FeatureSet(), source=source)
