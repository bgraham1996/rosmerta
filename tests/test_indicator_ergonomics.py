"""Market Indicator API ergonomics: construction-time parameter checks, the
conn-first argument order (legacy order still accepted), and the batch helpers.
DB-free: the shared ``FakeDB`` from ``conftest.py``."""
import pandas as pd
import pytest

from data_models import Asset, Market
from indicators import Indicator, check_params, indicator_params


@pytest.fixture
def market_db(db, utc):
    db.stocks["BETA"] = (2, "Beta Inc")
    db.prices[2] = [
        (2, utc(2024, 1, 2, 9), 20.0, 21.0, 19.0, 20.5, 400.0),
        (2, utc(2024, 1, 2, 10), 20.5, 22.0, 20.0, 21.0, 500.0),
        (2, utc(2024, 1, 2, 11), 21.0, 21.5, 20.5, 20.8, 350.0),
    ]
    db.watchlists["core"] = ["ACME", "BETA"]
    return db


def _market(market_db, date_bounds):
    start, end = date_bounds
    conn = market_db.conn()
    m = Market(conn, start, end, stock_list="core")
    m.seed_assets(conn)
    m.populate_assets(conn)
    return m, conn


# ---------------------------------------------------------------- validation
def test_indicator_params_lists_arguments_after_the_input():
    import inspect
    p = indicator_params('days_offset_gain')
    assert list(p) == ['days_ahead', 'bars_per_day', 'mode', 'offset_column']
    assert indicator_params('sma')['window'] is inspect.Parameter.empty


def test_misspelt_parameter_fails_at_construction():
    with pytest.raises(TypeError) as e:
        Indicator('days_offset_gain', days=5)
    msg = str(e.value)
    assert "unknown parameter(s) days" in msg and 'days_ahead=20' in msg


def test_missing_required_parameter_fails_at_construction():
    with pytest.raises(TypeError, match="missing required window"):
        Indicator('sma')


def test_valid_parameters_pass():
    assert Indicator('rsi').params == {}
    assert Indicator('ema', window=9).key == ('ema', (('window', 9),))
    check_params('macd', {'fast': 5, 'slow': 10})          # no error


def test_unknown_name_still_value_error():
    with pytest.raises(ValueError, match="Unknown Indicator"):
        Indicator('nope')


# ---------------------------------------------------------------- argument order
def test_asset_add_indicator_conn_first_and_legacy(conn, date_bounds):
    start, end = date_bounds
    a = Asset(conn, "ACME", start, end)
    first = a.add_indicator(conn, Indicator("sma", window=2))
    assert a.get_indicator("sma", window=2) is first
    legacy = a.add_indicator(Indicator("ema", window=2), conn)
    assert a.get_indicator("ema", window=2) is legacy


def test_market_add_indicators_both_orders_and_string_hint(market_db, date_bounds):
    m, conn = _market(market_db, date_bounds)
    assert m.add_indicators(conn, Indicator('sma', window=2)) is True
    assert m.add_indicators(Indicator('ema', window=2), conn) is True
    for asset in m.assets.values():
        assert asset.get_indicator('sma', window=2) is not None
        assert asset.get_indicator('ema', window=2) is not None
    with pytest.raises(TypeError, match="add_indicator_family"):
        m.add_indicators(conn, 'ema', [9])


# ---------------------------------------------------------------- batch helpers
def test_add_indicator_family(market_db, date_bounds):
    m, conn = _market(market_db, date_bounds)
    fam = m.add_indicator_family(conn, 'ema', 'window', [1, 2, 3])
    assert [i.params['window'] for i in fam] == [1, 2, 3]
    for w in (1, 2, 3):
        panel = m.get_indicator_panel(conn, 'ema', window=w)
        assert {'ACME', 'BETA'} <= set(panel.columns)
    # window=1 EMA equals the close itself
    p1 = m.get_indicator_panel(conn, 'ema', window=1)
    closes = m.get_panel(conn, 'close')
    pd.testing.assert_series_equal(p1['BETA'].dropna().reset_index(drop=True),
                                   closes['BETA'].dropna().reset_index(drop=True),
                                   check_names=False)


def test_family_with_fixed_params_and_source(market_db, date_bounds):
    m, conn = _market(market_db, date_bounds)
    fam = m.add_indicator_range(conn, 'days_offset_gain', 'days_ahead', 1, 3,
                                source=['timestamp', 'close'], bars_per_day=1)
    assert [(i.params['days_ahead'], i.params['bars_per_day']) for i in fam] == [(1, 1), (2, 1)]
    assert m._indicators[fam[0].key] == ['timestamp', 'close']
    beta = m.assets['BETA'].get_indicator('days_offset_gain', days_ahead=1, bars_per_day=1)
    assert beta._result.iloc[0] == pytest.approx(21.0 / 20.5 - 1)


def test_family_validates_everything_before_computing(market_db, date_bounds):
    m, conn = _market(market_db, date_bounds)
    with pytest.raises(TypeError):
        m.add_indicator_family(conn, 'days_offset_gain', 'days', [5, 10])
    assert not m._indicators                                   # nothing was applied
    with pytest.raises(TypeError, match="varying parameter"):
        m.add_indicator_family(conn, 'ema', 'window', [2], window=3)
