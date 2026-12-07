"""Dividend returns: analyse potential dividend returns across a watchlist.

Panels live in tabs under one shared controls row:

- **Screener**: an AG Grid with one row per dividend payer (yield, growth,
  streaks, payout/FCF cover, yield vs its own 5-year range, estimated next
  ex-date). Clicking a row publishes it to the ``selected-symbol`` store,
  which opens the Stock tab on that ticker.
- **Stock** (drill-down): a stat strip, payment history with calendar-year
  totals, trailing yield against its 5-year range, and price with ex-dates.
  A ticker can also be typed; it needn't be in the selected watchlist.

- **Ex-date behaviour**: an event study of prices around ex-dates across the
  watchlist (average path with IQR band, optional market adjustment, the
  Stock tab's ticker overlaid) plus per-stock drop / recovery / buy-before
  statistics.

- **Income**: what investing in a set of payers would pay, **$1,000 each by
  default** (editable per row): annual/monthly income and yield on cost, a
  12-month payment calendar by estimated ex-date month, and an N-year
  projection with and without reinvesting.

- **Total return**: over a chosen window (1/3/5 years, since 2020, custom),
  each stock's return split into price and dividends, with the total when
  dividends are reinvested; the Stock tab's ticker is highlighted.

All maths lives in ``dividend_analysis``; this module only shapes rows and
lays them out. Nothing touches the DB at import time, so the dashboard still
starts when Postgres is down.
"""
from __future__ import annotations

import math
from datetime import date, datetime
from typing import Optional

import dash_ag_grid as dag
from dash import Dash, Input, Output, State, dcc, html

from dashboards.base import View
from dashboards.registry import register_view
from dashboards.theme import (
    ACCENT,
    BORDER,
    NEGATIVE,
    SURFACE,
    SURFACE_ALT,
    TEXT,
    TEXT_DIM,
    TEXT_MUTED,
    WARN,
)

DEFAULT_WATCHLIST = "dividends"

#: Checklist values for the screener's "show" options.
SHOW_STOPPED = "stopped"
SHOW_NON_PAYERS = "non_payers"
HIDE_HIGH_PAYOUT = "hide_high_payout"


# ── Pure helpers (unit-tested) ──────────────────────────────────────────
def _clean(value):
    """JSON-safe cell value: NaN/NaT → None, dates → ISO strings, numpy → py."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()[:10]
    if hasattr(value, "item"):  # numpy scalar
        return _clean(value.item())
    try:
        import pandas as pd
        if value is pd.NaT:
            return None
    except ImportError:  # pragma: no cover
        pass
    return value


def _flags(row: dict) -> str:
    parts = []
    if row.get("payments", 0) == 0:
        parts.append("no dividends")
    elif row.get("stopped"):
        parts.append("stopped")
    if row.get("variable"):
        parts.append("variable")
    if row.get("specials_5y"):
        n = row["specials_5y"]
        parts.append(f"{n} special{'s' if n != 1 else ''}")
    return ", ".join(parts)


def metrics_to_rows(metrics) -> list[dict]:
    """``compute_metrics`` DataFrame → AG Grid row dicts (JSON-safe)."""
    rows = []
    for rec in metrics.to_dict("records"):
        row = {k: _clean(v) for k, v in rec.items()}
        row["flags"] = _flags(row)
        rows.append(row)
    return rows


def filter_rows(rows: list[dict], min_yield_pct: Optional[float] = None,
                min_streak: Optional[int] = None, show: Optional[list] = None) -> list[dict]:
    """Apply the screener's controls.

    ``min_yield_pct`` is in percent and tests the forward yield (TTM when
    there's no forward figure). ``show`` holds the checklist values:
    stopped payers and non-payers are hidden unless listed, and
    ``HIDE_HIGH_PAYOUT`` drops rows whose GAAP payout ratio is over 100%.
    """
    show = set(show or [])
    out = []
    for r in rows:
        if r.get("payments", 0) == 0:
            if SHOW_NON_PAYERS not in show:
                continue
        elif r.get("stopped") and SHOW_STOPPED not in show:
            continue
        if min_yield_pct:
            y = r.get("forward_yield")
            if y is None:
                y = r.get("ttm_yield")
            if y is None or y * 100 < min_yield_pct:
                continue
        if min_streak and (r.get("no_cut_streak") or 0) < min_streak:
            continue
        if HIDE_HIGH_PAYOUT in show and (r.get("payout_ratio") or 0) > 1:
            continue
        out.append(r)
    return out


def freshness_text(data, as_of) -> str:
    """One line saying how current the numbers are."""
    parts = []
    if not data.closes.empty:
        parts.append(f"prices to {data.closes['date'].max():%Y-%m-%d}")
    if not data.dividends.empty:
        parts.append(f"latest ex-date {data.dividends['ex_date'].max():%Y-%m-%d}")
    if as_of is not None:
        parts.append(f"yields as of {as_of:%Y-%m-%d}")
    parts.append("next ex-dates are estimates (no announced dates in the data)")
    return " · ".join(parts)


def _pct(v, digits=2):
    return "—" if v is None else f"{v * 100:.{digits}f}%"


def headline_items(m: dict) -> list[tuple[str, str]]:
    """The drill-down's stat strip, as (label, display value) pairs."""
    cagr_max = m.get("cagr_max")
    max_label = f"Growth max ({m.get('cagr_max_years')}y)" if cagr_max is not None else "Growth max"
    fwd = _pct(m.get("forward_yield"))
    if m.get("variable") and m.get("forward_yield") is not None:
        fwd += " (TTM, variable)"
    payout = m.get("payout_ratio")
    nxt = m.get("next_ex_date_est")
    return [
        ("Last close", "—" if m.get("last_close") is None else f"${m['last_close']:.2f}"),
        ("TTM yield", _pct(m.get("ttm_yield"))),
        ("Fwd yield", "stopped" if m.get("stopped") else fwd),
        ("Growth 5y", _pct(m.get("cagr_5y"), 1)),
        (max_label, _pct(cagr_max, 1)),
        ("No-cut / growth yrs", f"{m.get('no_cut_streak', 0)} / {m.get('growth_streak', 0)}"),
        ("GAAP payout", _pct(payout, 0)),
        ("FCF cover", "—" if m.get("fcf_coverage") is None else f"{m['fcf_coverage']:.2f}×"),
        ("Next ex (est.)", "—" if nxt is None else str(nxt)[:10]),
    ]


def stock_view_data(data, symbol: str) -> dict:
    """Everything the drill-down renders for one stock (pure; no DB).

    Returns ``metrics`` (the ``stock_metrics`` dict), ``headline`` pairs,
    ``totals`` (calendar-year totals), ``yield_history`` and a ``status``
    line. ``as_of`` is the stock's own latest close.
    """
    import dividend_analysis as da

    as_of = da.default_as_of(data)
    if as_of is None:
        as_of = pd_timestamp_today()
    name = data.members["name"].iloc[0] if not data.members.empty else None
    metrics = da.stock_metrics(symbol, data.dividends, data.closes, data.fundamentals,
                               as_of, name=name)
    totals = da.calendar_totals(data.dividends, as_of)
    history = da.yield_history(data.dividends, data.closes)
    n_reg = int((data.dividends["dividend_type"] == "regular").sum()) if not data.dividends.empty else 0
    n_spec = len(data.dividends) - n_reg
    title = f"{symbol}" + (f" — {name}" if name and name != symbol else "")
    if data.dividends.empty:
        status = f"{title}: no dividends on record."
    else:
        first = data.dividends["ex_date"].min()
        status = (f"{title}: {n_reg} regular"
                  + (f" + {n_spec} special" if n_spec else "")
                  + f" payments since {first:%Y-%m-%d} · as of {as_of:%Y-%m-%d}"
                  + (" · paid on a variable schedule" if metrics.get("variable") else "")
                  + (" · appears to have stopped paying" if metrics.get("stopped") else ""))
    if data.dividends.empty:
        # A non-payer: no stat strip (it would read "stopped", "0%"), and no
        # flat-zero yield line.
        return {"metrics": metrics, "headline": [], "totals": totals,
                "yield_history": history.iloc[0:0], "status": status}
    return {"metrics": metrics, "headline": headline_items(metrics), "totals": totals,
            "yield_history": history, "status": status}


def event_headline(events) -> list[tuple[str, str]]:
    """Stat strip for the ex-date tab, over all events in ``events``."""
    import dividend_analysis as da

    if events.empty:
        return []
    rec = events["recovery_days"].astype(float)
    items = [
        ("Events", f"{len(events):,} / {events['symbol'].nunique()} stocks"),
        ("Median day-0 drop", f"{events['drop_ratio'].median():.2f}× dividend"),
        ("Recovered in window", _pct(rec.notna().mean(), 0)),
        ("Median days to recover", "—" if rec.dropna().empty else f"{rec.median():.0f}"),
    ]
    for k in da.BUY_BEFORE_DAYS:
        r = events[f"buy_{k}d"].astype(float)
        items.append((f"Buy {k}d before: hit / median",
                      f"{_pct((r > 0).mean(), 0)} / {_pct(r.median())}"))
    return items


def event_rows(summary) -> list[dict]:
    """``event_stock_summary`` → JSON-safe AG Grid rows."""
    return [{k: _clean(v) for k, v in rec.items()} for rec in summary.to_dict("records")]


def ex_date_view_data(data, adjust: bool, ticker: Optional[str] = None,
                      stock_data=None) -> dict:
    """Everything the ex-date tab renders (pure; no DB).

    ``data`` is the watchlist; ``stock_data`` is a single stock's data when
    the overlay ticker is not in the watchlist. With ``adjust`` the
    watchlist's equal-weight index is subtracted from every move, including
    the overlay stock's.
    """
    import dividend_analysis as da

    market = da.market_index(data.closes) if adjust else None
    events = da.watchlist_events(data, adjust_market=adjust, market=market)
    stock_events = None
    if ticker:
        if stock_data is not None:
            stock_events = da.watchlist_events(stock_data, adjust_market=adjust, market=market)
        else:
            stock_events = events[events["symbol"] == ticker]
    summary = da.event_stock_summary(events)
    n_stocks = events["symbol"].nunique() if not events.empty else 0
    if events.empty:
        status = "No ex-date events with a full price window in this watchlist."
    else:
        status = (f"{len(events):,} ex-dates across {n_stocks} stocks, "
                  f"{events['ex_date'].min():%Y-%m-%d} → {events['ex_date'].max():%Y-%m-%d} "
                  "(prices start 2020, so a quarterly payer has ~27 events: "
                  "per-stock medians are noisy).")
        if ticker:
            n = 0 if stock_events is None else len(stock_events)
            status += f" Overlay {ticker}: {n} events." if n else f" {ticker}: no events to overlay."
    return {
        "events": events,
        "path": da.event_path_summary(events),
        "stock_path": (da.event_path_summary(stock_events)
                       if stock_events is not None and not stock_events.empty else None),
        "median_yield": float(events["yield"].median()) if not events.empty else None,
        "headline": event_headline(events),
        "rows": event_rows(summary),
        "status": status,
    }


def event_column_defs() -> list[dict]:
    hit = _style_if("params.value !== null && params.value >= 0.6", "#9ece6a")
    neg = _style_if("params.value !== null && params.value < 0", NEGATIVE)
    cols = [
        {"field": "symbol", "headerName": "Ticker", "pinned": "left", "width": 95,
         "filter": True},
        {"field": "events", "headerName": "Events", "width": 90, "type": "numericColumn"},
        _num_col("median_yield", "Div / price", _PCT, width=105,
                 headerTooltip="Median dividend as a share of the close the day before"),
        _num_col("median_drop_ratio", "Day-0 drop", _RATIO, width=110,
                 headerTooltip="Median day-0 fall as a multiple of the dividend "
                               "(1.00× = fell by exactly the dividend)"),
        _num_col("median_recovery_days", "Days to recover", _PRICE.replace("toFixed(2)",
                 "toFixed(1)"), width=130,
                 headerTooltip="Median trading days back to the day −1 close, over the "
                               "events that recovered within 10 days"),
        _num_col("recovered_share", "Recovered ≤10d", _PCT1.replace("toFixed(1)", "toFixed(0)"),
                 width=130),
    ]
    import dividend_analysis as da
    for k in da.BUY_BEFORE_DAYS:
        cols.append(_num_col(f"buy_{k}d_hit_rate", f"Buy −{k}d hit",
                             _PCT1.replace("toFixed(1)", "toFixed(0)"), width=110, cellStyle=hit,
                             headerTooltip=f"Share of events where buying at the close {k} "
                                           "trading days before the ex-date and selling on "
                                           "day 10 made money, dividend included"))
        cols.append(_num_col(f"buy_{k}d_median", f"Buy −{k}d median", _PCT, width=125,
                             cellStyle=neg))
    return cols


#: How many tickers the income projector starts with.
DEFAULT_INCOME_TICKERS = 5


#: Minimum no-cut streak for a ticker to be in the default selection.
DEFAULT_INCOME_MIN_STREAK = 3


def default_income_tickers(metrics, n: int = DEFAULT_INCOME_TICKERS) -> list[str]:
    """Starting selection: the ``n`` highest forward yields among payers that
    pay on a regular schedule and haven't cut for ``DEFAULT_INCOME_MIN_STREAK``
    years (so recent cutters like ARE and FMC don't lead the list)."""
    if metrics.empty:
        return []
    streak = metrics["no_cut_streak"].fillna(0).astype(int)
    ok = metrics[~metrics["stopped"].astype(bool) & ~metrics["variable"].astype(bool)
                 & metrics["forward_yield"].notna() & (streak >= DEFAULT_INCOME_MIN_STREAK)]
    return list(ok.sort_values("forward_yield", ascending=False)["symbol"].head(n))


def income_ticker_options(metrics) -> list[dict]:
    """Dropdown options: every payer in the watchlist, labelled with its
    forward (or TTM) yield."""
    opts = []
    for r in metrics.sort_values("symbol").to_dict("records"):
        if not r.get("payments"):
            continue
        y = r.get("forward_yield")
        if y is None or (isinstance(y, float) and math.isnan(y)):
            y = r.get("ttm_yield")
        tag = "stopped" if r.get("stopped") else _pct(y)
        opts.append({"label": f"{r['symbol']} · {tag}", "value": r["symbol"]})
    return opts


def merge_amounts(tickers: list[str], rows: Optional[list[dict]], default_amount,
                  reset: bool = False) -> dict[str, float]:
    """Amount per ticker for the projector: what's already in the grid,
    ``default_amount`` for new tickers (or for all of them when ``reset``)."""
    default_amount = float(default_amount or da_default_amount())
    current = {} if reset else {r["symbol"]: r.get("amount") for r in (rows or [])}
    out = {}
    for t in tickers or []:
        amount = current.get(t)
        try:
            amount = float(amount)
        except (TypeError, ValueError):
            amount = default_amount
        out[t] = amount if amount >= 0 else default_amount
    return out


#: Total-return window presets: label → years back from the as-of date
#: (``None`` = from the first close in the data).
TR_PRESETS = {"1y": 1, "3y": 3, "5y": 5, "since_2020": None}
TR_PRESET_LABELS = {"1y": "1 year", "3y": "3 years", "5y": "5 years",
                    "since_2020": "Since 2020", "custom": "Custom"}


def window_dates(preset: str, as_of, earliest, custom_start=None, custom_end=None):
    """(start, end) Timestamps for a total-return window. ``custom`` uses the
    date pickers (falling back to the full range); the others end at
    ``as_of``. Nothing starts before ``earliest`` (the first close)."""
    import pandas as pd

    as_of, earliest = pd.Timestamp(as_of), pd.Timestamp(earliest)
    if preset == "custom":
        start = pd.Timestamp(custom_start) if custom_start else earliest
        end = pd.Timestamp(custom_end) if custom_end else as_of
    else:
        years = TR_PRESETS.get(preset, 1)
        start = earliest if years is None else as_of - pd.DateOffset(years=years)
        end = as_of
    start = max(start, earliest)
    end = min(end, as_of)
    return start, end


def total_return_view_data(data, start, end, include_non_payers: bool = False) -> dict:
    """Everything the total-return tab renders (pure; no DB)."""
    import dividend_analysis as da

    df = da.watchlist_total_returns(data, start, end, include_non_payers=include_non_payers)
    headline, status = [], "No stocks with prices in this window."
    if not df.empty:
        most = int((df["dividend_share"].fillna(0) >= 0.5).sum())
        headline = [
            ("Stocks", f"{len(df)}"),
            ("Median price return", _pct(df["price_return"].median(), 1)),
            ("Median dividend return", _pct(df["dividend_return"].median(), 1)),
            ("Median total (reinvested)", _pct(df["total_return_reinvested"].median(), 1)),
            ("Median per year", _pct(df["annualised_total"].median(), 1)),
            ("Dividends ≥ half the move", f"{most} of {len(df)}"),
        ]
        late = int(df["late_start"].sum())
        status = (f"{pd_fmt(start)} → {pd_fmt(end)} ({(end - start).days / 365.25:.1f} yrs). "
                  "Bars: price + dividends (simple); diamond: total with dividends reinvested "
                  "at the ex-date close."
                  + (f" {late} stock{'s' if late != 1 else ''} start later than the window "
                     "(shorter history; see the table)." if late else ""))
    rows = [{k: _clean(v) for k, v in r.items()} for r in df.to_dict("records")]
    return {"df": df, "headline": headline, "rows": rows, "status": status}


def pd_fmt(ts) -> str:
    return f"{ts:%Y-%m-%d}"


def total_return_column_defs() -> list[dict]:
    neg = _style_if("params.value !== null && params.value < 0", NEGATIVE)
    pct0 = _PCT1.replace("toFixed(1)", "toFixed(0)")
    return [
        {"field": "symbol", "headerName": "Ticker", "pinned": "left", "width": 95,
         "filter": True},
        _num_col("price_return", "Price", _PCT1, width=100, cellStyle=neg),
        _num_col("dividend_return", "Dividends", _PCT1, width=110),
        _num_col("total_return", "Total (simple)", _PCT1, width=125, cellStyle=neg),
        _num_col("total_return_reinvested", "Total (reinvested)", _PCT1, width=145,
                 cellStyle=neg, sort="desc"),
        _num_col("annualised_total", "Per year", _PCT1, width=100, cellStyle=neg),
        _num_col("dividend_share", "Div share", pct0, width=105,
                 headerTooltip="Dividend return ÷ (|price return| + dividend return)"),
        {"field": "dividends", "headerName": "Payments", "width": 105, "type": "numericColumn"},
        {"field": "start_date", "headerName": "From", "width": 115},
        {"field": "end_date", "headerName": "To", "width": 115},
    ]


def pd_empty_calendar():
    import pandas as pd
    return pd.DataFrame(columns=["month", "symbol", "amount"])


def da_default_amount() -> float:
    import dividend_analysis as da
    return da.DEFAULT_INVESTMENT


def income_view_data(metrics, divs_by_symbol: dict, amounts: dict, default_amount,
                     years: int, as_of) -> dict:
    """Everything the income tab renders (pure; no DB)."""
    import dividend_analysis as da

    positions = da.income_positions(metrics, amounts, default_amount or da.DEFAULT_INVESTMENT)
    calendar = da.payment_calendar(positions, divs_by_symbol, as_of)
    plain = da.project_income(positions, years, reinvest=False)
    reinvested = da.project_income(positions, years, reinvest=True)

    invested = float(positions["amount"].sum()) if not positions.empty else 0.0
    income = float(positions["annual_income"].sum()) if not positions.empty else 0.0
    headline = []
    if not positions.empty:
        last_plain = plain[plain["year"] == years]
        last_re = reinvested[reinvested["year"] == years]
        headline = [
            ("Invested", f"${invested:,.0f} in {len(positions)}"),
            ("Annual income", f"${income:,.2f}"),
            ("Per month (avg)", f"${income / 12:,.2f}"),
            ("Yield on cost", _pct(income / invested if invested else None)),
            (f"Year {years} income: spent / reinvested",
             f"${last_plain['income'].sum():,.0f} / ${last_re['income'].sum():,.0f}"),
            (f"Year {years} value: spent / reinvested",
             f"${last_plain['value'].sum():,.0f} / ${last_re['value'].sum():,.0f}"),
        ]
    rows = []
    for r in positions.to_dict("records"):
        row = {k: _clean(v) for k, v in r.items()}
        row["growth_label"] = f"{r['growth'] * 100:+.1f}% ({r['growth_source']})"
        rows.append(row)
    return {"positions": positions, "rows": rows, "headline": headline, "calendar": calendar,
            "plain": plain, "reinvested": reinvested}


INCOME_ASSUMPTIONS = (
    "Shares are bought at the last close. Annual income uses the forward dividend "
    "(latest regular payment × payments per year; TTM for variable payers). The calendar "
    "spreads each stock's income over its estimated ex-dates in the next 12 months, by "
    "ex-date month (there are no pay dates in the data). The projection grows each "
    "dividend at its 5-year growth rate (longest available otherwise), capped at ±15% a "
    "year, and assumes a constant yield, so the price grows at the same rate. Reinvesting "
    "buys more shares once a year at that year's price. No tax or withholding."
)


def income_column_defs() -> list[dict]:
    money = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return '$' + params.value.toLocaleString(undefined, {minimumFractionDigits: 2,
                                                         maximumFractionDigits: 2});
}
"""
    return [
        {"field": "symbol", "headerName": "Ticker", "pinned": "left", "width": 95},
        {"field": "amount", "headerName": "Amount ✎", "width": 120, "editable": True,
         "type": "numericColumn", "valueFormatter": {"function": money},
         "cellEditor": "agNumberCellEditor", "cellEditorParams": {"min": 0},
         "headerTooltip": "Click to edit the amount invested in this ticker"},
        _num_col("price", "Price", _PRICE, width=95),
        _num_col("shares", "Shares", _PRICE.replace("toFixed(2)", "toFixed(3)"), width=100),
        _num_col("annual_dps", "Div / share / yr", money, width=130),
        _num_col("annual_income", "Annual income", money, width=130),
        _num_col("monthly_income", "Per month", money, width=115),
        _num_col("yield_on_cost", "Yield on cost", _PCT, width=120),
        {"field": "growth_label", "headerName": "Growth used", "width": 150,
         "headerTooltip": "Dividend growth assumed in the projection (5y rate, else the "
                          "longest available; capped at ±15%)"},
        {"field": "note", "headerName": "Notes", "width": 170,
         "valueFormatter": {"function": _TEXT}},
    ]


def pd_timestamp_today():
    import pandas as pd
    return pd.Timestamp.today().normalize()


_HEADLINE_ROW = {"display": "flex", "flexWrap": "wrap", "gap": "0.75rem", "marginBottom": "1rem"}


def _stat(label: str, value: str) -> html.Div:
    return html.Div([
        html.Div(label, style={"color": TEXT_DIM, "fontSize": "11px", "textTransform": "uppercase",
                               "letterSpacing": "0.05em"}),
        html.Div(value, style={"color": TEXT, "fontSize": "16px", "marginTop": "0.15rem"}),
    ], className="panel", style={"padding": "0.6rem 0.9rem", "minWidth": "110px"})


# ── AG Grid formatters (JS strings) ─────────────────────────────────────
_PCT = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return (params.value * 100).toFixed(2) + '%';
}
"""

_PCT1 = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return (params.value * 100).toFixed(1) + '%';
}
"""

_CAGR_MAX = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    const yrs = params.data.cagr_max_years;
    return (params.value * 100).toFixed(1) + '%' + (yrs ? ' (' + yrs + 'y)' : '');
}
"""

_RATIO = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return params.value.toFixed(2) + '×';
}
"""

_PRICE = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return params.value.toFixed(2);
}
"""

_TEXT = """
function(params) {
    return (params.value === null || params.value === undefined || params.value === '')
        ? '—' : params.value;
}
"""

# Yield-range ribbon: track from the 5y min to max yield, marker at the
# current TTM yield, median as a tick. Hover shows the percentile.
_YIELD_RIBBON = f"""
class YieldRibbon {{
    init(params) {{
        const lo = params.data.yield_min, hi = params.data.yield_max;
        const med = params.data.yield_median, cur = params.data.ttm_yield;
        const pctl = params.data.yield_percentile;
        const yrs = params.data.yield_range_years;
        this.eGui = document.createElement('div');
        this.eGui.style.cssText = 'width:100%;height:100%;display:flex;align-items:center;';
        if (lo === null || hi === null || cur === null || hi <= lo || pctl === null) {{
            this.eGui.innerHTML = '<span style="color:{TEXT_DIM};font-size:11px;">—</span>';
            return;
        }}
        const W = 220, H = 28, pad = 40, y = H / 2;
        const x0 = pad, x1 = W - pad, len = x1 - x0;
        const at = v => x0 + Math.max(0, Math.min(1, (v - lo) / (hi - lo))) * len;
        const f = v => (v * 100).toFixed(1) + '%';
        const tip = 'TTM yield ' + f(cur) + ' — ' + Math.round(pctl * 100)
                  + 'th percentile of the last ' + yrs + ' yrs (median ' + f(med) + ')';
        this.eGui.title = tip;
        this.eGui.innerHTML = `
          <svg width="100%" height="${{H}}" viewBox="0 0 ${{W}} ${{H}}" preserveAspectRatio="none"
               xmlns="http://www.w3.org/2000/svg">
            <text x="${{x0 - 4}}" y="${{y + 4}}" text-anchor="end" font-size="10"
                  fill="{TEXT_MUTED}" font-family="-apple-system, sans-serif">${{f(lo)}}</text>
            <text x="${{x1 + 4}}" y="${{y + 4}}" text-anchor="start" font-size="10"
                  fill="{TEXT_MUTED}" font-family="-apple-system, sans-serif">${{f(hi)}}</text>
            <line x1="${{x0}}" y1="${{y}}" x2="${{x1}}" y2="${{y}}"
                  stroke="{BORDER}" stroke-width="3" stroke-linecap="round" />
            <line x1="${{at(med)}}" y1="${{y - 5}}" x2="${{at(med)}}" y2="${{y + 5}}"
                  stroke="{TEXT_DIM}" stroke-width="1.5" />
            <circle cx="${{at(cur)}}" cy="${{y}}" r="5" fill="{ACCENT}"
                    stroke="{SURFACE_ALT}" stroke-width="1.5" />
          </svg>`;
    }}
    getGui() {{ return this.eGui; }}
    refresh() {{ return false; }}
}}
"""


def _num_col(field, header, formatter, width=110, **extra):
    col = {"field": field, "headerName": header, "width": width,
           "type": "numericColumn", "filter": "agNumberColumnFilter",
           "valueFormatter": {"function": formatter}}
    col.update(extra)
    return col


def _style_if(condition: str, colour: str) -> dict:
    return {"styleConditions": [{"condition": condition, "style": {"color": colour}}]}


def column_defs() -> list[dict]:
    negative = _style_if("params.value !== null && params.value < 0", NEGATIVE)
    return [
        {"field": "symbol", "headerName": "Ticker", "pinned": "left", "width": 95,
         "filter": True},
        {"field": "name", "headerName": "Name", "width": 200, "filter": True,
         "tooltipField": "name"},
        _num_col("last_close", "Last", _PRICE, width=90),
        _num_col("ttm_yield", "TTM yield", _PCT, width=105),
        _num_col("forward_yield", "Fwd yield", _PCT, width=105, sort="desc",
                 headerTooltip="Latest regular payment × payments per year "
                               "(TTM for variable payers)"),
        _num_col("cagr_3y", "Growth 3y", _PCT1, width=100, cellStyle=negative),
        _num_col("cagr_5y", "Growth 5y", _PCT1, width=100, cellStyle=negative),
        _num_col("cagr_max", "Growth max", _CAGR_MAX, width=125, cellStyle=negative,
                 headerTooltip="Annual growth of the dividend run rate over the "
                               "longest history available"),
        {"field": "no_cut_streak", "headerName": "No-cut yrs", "width": 105,
         "type": "numericColumn", "filter": "agNumberColumnFilter",
         "headerTooltip": "Consecutive year ends without a cut (history starts 2017)"},
        {"field": "growth_streak", "headerName": "Growth yrs", "width": 105,
         "type": "numericColumn", "filter": "agNumberColumnFilter"},
        _num_col("payout_ratio", "GAAP payout", _PCT1, width=115,
                 cellStyle=_style_if("params.value !== null && params.value > 1", WARN),
                 headerTooltip="TTM regular dividend ÷ TTM GAAP diluted EPS; one-off "
                               "charges can inflate it"),
        _num_col("fcf_coverage", "FCF cover", _RATIO, width=100,
                 cellStyle=_style_if("params.value !== null && params.value < 1", WARN),
                 headerTooltip="Latest FY free cash flow ÷ dividends paid that year"),
        {"headerName": "Yield vs 5y range", "colId": "yield_range", "width": 240,
         "sortable": False, "filter": False, "cellRenderer": _YIELD_RIBBON,
         "headerTooltip": "Where today's TTM yield sits in its own 5-year range "
                          "(right = high yield = cheap vs its history)"},
        _num_col("yield_percentile", "Yield pctl", _PCT1.replace("toFixed(1)", "toFixed(0)"),
                 width=100),
        {"field": "frequency", "headerName": "Freq", "width": 105, "filter": True,
         "valueFormatter": {"function": _TEXT}},
        {"field": "next_ex_date_est", "headerName": "Next ex (est.)", "width": 125,
         "valueFormatter": {"function": _TEXT}},
        {"field": "flags", "headerName": "Notes", "width": 170, "filter": True,
         "tooltipField": "flags", "valueFormatter": {"function": _TEXT}},
    ]


# ── DB access (only inside callbacks) ───────────────────────────────────
def _connect():
    import psycopg2
    from db_config import get_db_config
    return psycopg2.connect(**get_db_config())


def _watchlist_names(conn) -> list[str]:
    with conn.cursor() as cur:
        cur.execute("SELECT DISTINCT list_name FROM watchlist_members ORDER BY list_name")
        return [r[0] for r in cur.fetchall()]


_TAB_STYLE = {"backgroundColor": SURFACE, "color": TEXT_MUTED, "border": f"1px solid {BORDER}",
              "padding": "0.5rem 1rem"}
_TAB_SELECTED = {**_TAB_STYLE, "color": TEXT, "borderTop": f"2px solid {ACCENT}",
                 "backgroundColor": SURFACE_ALT}
_CHECK_LABEL = {"textTransform": "none", "letterSpacing": "normal", "fontSize": "13px",
                "color": TEXT, "fontWeight": 400, "marginRight": "1rem"}


@register_view("dividend_returns")
class DividendReturnsView(View):
    label = "Dividend Returns"

    def layout(self) -> html.Div:
        return html.Div([
            dcc.Store(id=self.cid("init"), data=True),
            dcc.Store(id=self.cid("selected-symbol")),

            # ── Shared controls ─────────────────────────────────────
            html.Div([
                html.Div([
                    html.Label("Watchlist"),
                    dcc.Dropdown(id=self.cid("watchlist"), options=[], value=None,
                                 clearable=False, style={"width": "220px"}),
                ], className="control-group"),
            ], className="controls-row"),
            html.Div(id=self.cid("freshness"),
                     style={"marginBottom": "0.75rem", "color": TEXT_DIM, "fontSize": "12px"}),

            dcc.Tabs(id=self.cid("tabs"), value="screener", children=[
                dcc.Tab(label="Screener", value="screener", style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._screener_layout()),
                dcc.Tab(label="Stock", value="stock", style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._stock_layout()),
                dcc.Tab(label="Ex-date behaviour", value="ex_date", style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._ex_date_layout()),
                dcc.Tab(label="Income", value="income", style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._income_layout()),
                dcc.Tab(label="Total return", value="total_return", style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._total_return_layout()),
            ]),
        ])

    def _total_return_layout(self) -> html.Div:
        return html.Div([
            html.Div([
                html.Div([
                    html.Label("Window"),
                    dcc.RadioItems(
                        id=self.cid("tr-preset"),
                        options=[{"label": v, "value": k} for k, v in TR_PRESET_LABELS.items()],
                        value="3y", inline=True, labelStyle=_CHECK_LABEL,
                        inputStyle={"marginRight": "0.35rem"},
                    ),
                ], className="control-group"),
                html.Div([
                    html.Label("Custom range"),
                    dcc.DatePickerRange(id=self.cid("tr-range"), display_format="YYYY-MM-DD",
                                        min_date_allowed="2020-01-01"),
                ], className="control-group"),
                html.Div([
                    html.Label("Options"),
                    dcc.Checklist(
                        id=self.cid("tr-options"),
                        options=[{"label": "Include non-payers", "value": "non_payers"}],
                        value=[], inline=True, labelStyle=_CHECK_LABEL,
                        inputStyle={"marginRight": "0.35rem"},
                    ),
                ], className="control-group"),
            ], className="controls-row", style={"marginTop": "1rem", "flexWrap": "wrap"}),
            html.Div(id=self.cid("tr-status"), style={"marginBottom": "0.75rem", "color": TEXT_MUTED}),
            html.Div(id=self.cid("tr-headline"), style=_HEADLINE_ROW),
            html.Div(dcc.Loading(dcc.Graph(id=self.cid("tr-chart"),
                                           config={"displayModeBar": False}),
                                 type="default", color=ACCENT),
                     className="panel", style={"marginBottom": "1rem"}),
            html.Div([
                dag.AgGrid(
                    id=self.cid("tr-grid"),
                    columnDefs=total_return_column_defs(),
                    rowData=[],
                    defaultColDef={"resizable": True, "sortable": True},
                    dashGridOptions={"rowHeight": 32, "headerHeight": 36, "animateRows": False,
                                     "tooltipShowDelay": 300, "suppressCellFocus": True},
                    style={"height": "50vh", "width": "100%"},
                    className="ag-theme-alpine-dark",
                ),
            ], className="panel"),
        ])

    def _income_layout(self) -> html.Div:
        import dividend_analysis as da

        def graph(name):
            return html.Div(dcc.Loading(dcc.Graph(id=self.cid(name),
                                                  config={"displayModeBar": False}),
                                        type="default", color=ACCENT),
                            className="panel", style={"marginBottom": "1rem"})

        return html.Div([
            html.Div([
                html.Div([
                    html.Label("Tickers"),
                    dcc.Dropdown(id=self.cid("income-tickers"), options=[], value=[], multi=True,
                                 placeholder="Pick dividend payers…",
                                 style={"minWidth": "420px"}),
                ], className="control-group"),
                html.Div([
                    html.Label("Amount each ($)"),
                    dcc.Input(id=self.cid("income-default"), type="number", min=0, step=100,
                              value=da.DEFAULT_INVESTMENT, debounce=True,
                              style={"width": "110px"}),
                ], className="control-group"),
                html.Div([
                    html.Label("Years"),
                    dcc.Input(id=self.cid("income-years"), type="number", min=1, max=40, step=1,
                              value=da.PROJECTION_YEARS, debounce=True,
                              style={"width": "80px"}),
                ], className="control-group"),
            ], className="controls-row", style={"marginTop": "1rem", "flexWrap": "wrap"}),
            html.Div("Changing \"Amount each\" resets every row to that amount; edit a row's "
                     "amount in the table to change just that ticker. Clicking a screener row "
                     "adds it here.",
                     style={"color": TEXT_DIM, "fontSize": "12px", "marginBottom": "0.75rem"}),
            html.Div(id=self.cid("income-headline"), style=_HEADLINE_ROW),
            html.Div([
                dag.AgGrid(
                    id=self.cid("income-grid"),
                    columnDefs=income_column_defs(),
                    rowData=[],
                    getRowId="params.data.symbol",
                    defaultColDef={"resizable": True, "sortable": True},
                    dashGridOptions={"rowHeight": 32, "headerHeight": 36, "animateRows": False,
                                     "tooltipShowDelay": 300, "singleClickEdit": True,
                                     "stopEditingWhenCellsLoseFocus": True},
                    style={"height": "260px", "width": "100%"},
                    className="ag-theme-alpine-dark",
                ),
            ], className="panel", style={"marginBottom": "1rem"}),
            graph("income-calendar"),
            graph("income-projection"),
            html.Div(INCOME_ASSUMPTIONS, style={"color": TEXT_DIM, "fontSize": "12px",
                                                "marginBottom": "1rem"}),
        ])

    def _ex_date_layout(self) -> html.Div:
        return html.Div([
            html.Div([
                html.Div([
                    html.Label("Options"),
                    dcc.Checklist(
                        id=self.cid("ex-adjust"),
                        options=[{"label": "Adjust for the market (equal-weight watchlist)",
                                  "value": "adjust"}],
                        value=[], inline=True, labelStyle=_CHECK_LABEL,
                        inputStyle={"marginRight": "0.35rem"},
                    ),
                ], className="control-group"),
                html.Div(id=self.cid("ex-overlay-note"),
                         style={"color": TEXT_DIM, "fontSize": "12px", "paddingBottom": "0.4rem"}),
            ], className="controls-row", style={"marginTop": "1rem"}),
            html.Div(id=self.cid("ex-status"), style={"marginBottom": "0.75rem", "color": TEXT_MUTED}),
            html.Div(id=self.cid("ex-headline"), style=_HEADLINE_ROW),
            html.Div(dcc.Loading(dcc.Graph(id=self.cid("ex-path-chart"),
                                           config={"displayModeBar": False}),
                                 type="default", color=ACCENT),
                     className="panel", style={"marginBottom": "1rem"}),
            html.Div([
                dag.AgGrid(
                    id=self.cid("ex-grid"),
                    columnDefs=event_column_defs(),
                    rowData=[],
                    defaultColDef={"resizable": True, "sortable": True},
                    dashGridOptions={"rowHeight": 32, "headerHeight": 36, "animateRows": False,
                                     "tooltipShowDelay": 300, "suppressCellFocus": True},
                    style={"height": "50vh", "width": "100%"},
                    className="ag-theme-alpine-dark",
                ),
            ], className="panel"),
        ])

    def _stock_layout(self) -> html.Div:
        def graph(name):
            return html.Div(dcc.Loading(dcc.Graph(id=self.cid(name),
                                                  config={"displayModeBar": False}),
                                        type="default", color=ACCENT),
                            className="panel", style={"marginBottom": "1rem"})

        return html.Div([
            html.Div([
                html.Div([
                    html.Label("Ticker"),
                    dcc.Input(id=self.cid("ticker"), type="text", value="", debounce=True,
                              placeholder="e.g. KO", style={"width": "120px"}),
                ], className="control-group"),
            ], className="controls-row", style={"marginTop": "1rem"}),
            html.Div(id=self.cid("stock-status"),
                     style={"marginBottom": "0.75rem", "color": TEXT_MUTED}),
            html.Div(id=self.cid("headline"), style=_HEADLINE_ROW),
            graph("payments-chart"),
            graph("yield-chart"),
            graph("price-chart"),
        ])

    def _screener_layout(self) -> html.Div:
        return html.Div([
            html.Div([
                html.Div([
                    html.Label("Min yield %"),
                    dcc.Input(id=self.cid("min-yield"), type="number", min=0, step=0.25,
                              placeholder="any", debounce=True, style={"width": "100px"}),
                ], className="control-group"),
                html.Div([
                    html.Label("Min no-cut years"),
                    dcc.Input(id=self.cid("min-streak"), type="number", min=0, max=10, step=1,
                              placeholder="any", debounce=True, style={"width": "100px"}),
                ], className="control-group"),
                html.Div([
                    html.Label("Options"),
                    dcc.Checklist(
                        id=self.cid("show"),
                        options=[
                            {"label": "Hide GAAP payout > 100%", "value": HIDE_HIGH_PAYOUT},
                            {"label": "Show stopped payers", "value": SHOW_STOPPED},
                            {"label": "Show non-payers", "value": SHOW_NON_PAYERS},
                        ],
                        value=[], inline=True, labelStyle=_CHECK_LABEL,
                        inputStyle={"marginRight": "0.35rem"},
                    ),
                ], className="control-group"),
            ], className="controls-row", style={"marginTop": "1rem"}),

            html.Div(id=self.cid("status"), style={"marginBottom": "0.75rem", "color": TEXT_MUTED}),

            html.Div([
                dcc.Loading(dag.AgGrid(
                    id=self.cid("grid"),
                    columnDefs=column_defs(),
                    rowData=[],
                    getRowId="params.data.symbol",
                    defaultColDef={"resizable": True, "sortable": True},
                    dashGridOptions={
                        "rowHeight": 34, "headerHeight": 36, "animateRows": False,
                        "rowSelection": "single", "tooltipShowDelay": 300,
                        "suppressCellFocus": True,
                    },
                    style={"height": "68vh", "width": "100%"},
                    className="ag-theme-alpine-dark",
                ), type="default", color=ACCENT),
            ], className="panel"),
        ])

    def register_callbacks(self, app: Dash) -> None:
        @app.callback(
            Output(self.cid("watchlist"), "options"),
            Output(self.cid("watchlist"), "value"),
            Input(self.cid("init"), "data"),
        )
        def _init(_):
            try:
                conn = _connect()
                try:
                    names = _watchlist_names(conn)
                finally:
                    conn.close()
            except Exception:
                return [], None
            value = DEFAULT_WATCHLIST if DEFAULT_WATCHLIST in names else (names[0] if names else None)
            return [{"label": n, "value": n} for n in names], value

        @app.callback(
            Output(self.cid("grid"), "rowData"),
            Output(self.cid("status"), "children"),
            Output(self.cid("freshness"), "children"),
            Input(self.cid("watchlist"), "value"),
            Input(self.cid("min-yield"), "value"),
            Input(self.cid("min-streak"), "value"),
            Input(self.cid("show"), "value"),
        )
        def _load(list_name, min_yield, min_streak, show):
            import dividend_analysis as da

            if not list_name:
                return [], "No watchlist (is the database reachable?).", ""
            try:
                conn = _connect()
                try:
                    data = da.load_watchlist_data(conn, list_name)
                finally:
                    conn.close()
                as_of = da.default_as_of(data)
                metrics = da.compute_metrics(data, as_of=as_of, include_non_payers=True)
            except Exception as exc:
                return [], f"Error loading {list_name}: {exc}", ""

            all_rows = metrics_to_rows(metrics)
            rows = filter_rows(all_rows, min_yield, min_streak, show)
            payers = sum(1 for r in all_rows if r.get("payments"))
            status = (f"{list_name}: showing {len(rows)} of {len(all_rows)} stocks "
                      f"({payers} have paid dividends). Click a row to select it.")
            return rows, status, freshness_text(data, as_of)

        @app.callback(
            Output(self.cid("selected-symbol"), "data"),
            Input(self.cid("grid"), "selectedRows"),
            prevent_initial_call=True,
        )
        def _select(selected):
            return selected[0]["symbol"] if selected else None

        @app.callback(
            Output(self.cid("ex-headline"), "children"),
            Output(self.cid("ex-path-chart"), "figure"),
            Output(self.cid("ex-grid"), "rowData"),
            Output(self.cid("ex-status"), "children"),
            Output(self.cid("ex-overlay-note"), "children"),
            Input(self.cid("watchlist"), "value"),
            Input(self.cid("ex-adjust"), "value"),
            Input(self.cid("ticker"), "value"),
        )
        def _load_ex_date(list_name, adjust, ticker):
            import dividend_analysis as da
            from dashboards.figures import dividends as figs
            from dashboards.symbols import resolve_symbol

            blank = figs.empty_figure(height=420)
            if not list_name:
                return [], blank, [], "No watchlist (is the database reachable?).", ""
            adjusted = "adjust" in (adjust or [])
            symbol, stock_data = None, None
            try:
                conn = _connect()
                try:
                    data = da.load_watchlist_data(conn, list_name)
                    if ticker and ticker.strip():
                        symbol = resolve_symbol(conn, ticker.strip())
                        if symbol and symbol not in set(data.members["symbol"]):
                            stock_data = da.load_stock_data(conn, symbol)
                finally:
                    conn.close()
                view = ex_date_view_data(data, adjusted, symbol, stock_data)
            except Exception as exc:
                return [], blank, [], f"Error loading {list_name}: {exc}", ""

            note = (f"Overlay: {symbol} (the Stock tab's ticker)" if symbol
                    else "Set a ticker on the Stock tab (or click a screener row) to overlay it.")
            fig = figs.event_path_figure(view["path"], view["stock_path"], symbol,
                                         view["median_yield"], adjusted)
            headline = [_stat(label, value) for label, value in view["headline"]]
            return headline, fig, view["rows"], view["status"], note

        @app.callback(
            Output(self.cid("income-tickers"), "options"),
            Output(self.cid("income-tickers"), "value"),
            Input(self.cid("watchlist"), "value"),
            Input(self.cid("selected-symbol"), "data"),
            State(self.cid("income-tickers"), "value"),
        )
        def _income_tickers(list_name, selected, current):
            from dash import ctx, no_update
            import dividend_analysis as da

            if not list_name:
                return [], []
            try:
                conn = _connect()
                try:
                    data = da.load_watchlist_data(conn, list_name)
                finally:
                    conn.close()
                metrics = da.compute_metrics(data)
            except Exception:
                return no_update, no_update
            options = income_ticker_options(metrics)
            valid = {o["value"] for o in options}
            current = [t for t in (current or []) if t in valid]
            if ctx.triggered_id == self.cid("selected-symbol"):
                if selected in valid and selected not in current:
                    current = current + [selected]
                return options, current
            return options, current or default_income_tickers(metrics)

        @app.callback(
            Output(self.cid("income-grid"), "rowData"),
            Output(self.cid("income-headline"), "children"),
            Output(self.cid("income-calendar"), "figure"),
            Output(self.cid("income-projection"), "figure"),
            Input(self.cid("income-tickers"), "value"),
            Input(self.cid("income-default"), "value"),
            Input(self.cid("income-years"), "value"),
            Input(self.cid("income-grid"), "cellValueChanged"),
            State(self.cid("watchlist"), "value"),
            State(self.cid("income-grid"), "rowData"),
        )
        def _income(tickers, default_amount, years, _edited, list_name, rows):
            from dash import ctx
            import dividend_analysis as da
            from dashboards.figures import dividends as figs

            blank = figs.empty_figure()
            if not list_name or not tickers:
                return [], [], figs.payment_calendar_figure(pd_empty_calendar()), blank
            years = int(years) if years and years > 0 else da.PROJECTION_YEARS
            reset = ctx.triggered_id == self.cid("income-default")
            amounts = merge_amounts(tickers, rows, default_amount, reset=reset)
            try:
                conn = _connect()
                try:
                    data = da.load_watchlist_data(conn, list_name)
                finally:
                    conn.close()
                as_of = da.default_as_of(data)
                metrics = da.compute_metrics(data, as_of=as_of)
                divs_by = dict(tuple(data.dividends.groupby("symbol")))
                view = income_view_data(metrics, divs_by, amounts, default_amount, years, as_of)
            except Exception as exc:
                return [], [_stat("Error", str(exc))], blank, blank
            headline = [_stat(label, value) for label, value in view["headline"]]
            return (view["rows"], headline, figs.payment_calendar_figure(view["calendar"]),
                    figs.income_projection_figure(view["plain"], view["reinvested"]))

        @app.callback(
            Output(self.cid("tr-headline"), "children"),
            Output(self.cid("tr-chart"), "figure"),
            Output(self.cid("tr-grid"), "rowData"),
            Output(self.cid("tr-status"), "children"),
            Input(self.cid("watchlist"), "value"),
            Input(self.cid("tr-preset"), "value"),
            Input(self.cid("tr-range"), "start_date"),
            Input(self.cid("tr-range"), "end_date"),
            Input(self.cid("tr-options"), "value"),
            Input(self.cid("ticker"), "value"),
        )
        def _total_return(list_name, preset, custom_start, custom_end, options, ticker):
            import dividend_analysis as da
            from dashboards.figures import dividends as figs

            blank = figs.empty_figure(height=460)
            if not list_name:
                return [], blank, [], "No watchlist (is the database reachable?)."
            try:
                conn = _connect()
                try:
                    data = da.load_watchlist_data(conn, list_name)
                finally:
                    conn.close()
                if data.closes.empty:
                    return [], blank, [], "No prices for this watchlist."
                start, end = window_dates(preset or "3y", da.default_as_of(data),
                                          data.closes["date"].min(), custom_start, custom_end)
                if end <= start:
                    return [], blank, [], "Pick an end date after the start date."
                view = total_return_view_data(data, start, end,
                                              include_non_payers="non_payers" in (options or []))
            except Exception as exc:
                return [], blank, [], f"Error loading {list_name}: {exc}"
            highlight = ticker.strip().upper() if ticker and ticker.strip() else None
            headline = [_stat(label, value) for label, value in view["headline"]]
            return (headline, figs.total_return_figure(view["df"], highlight),
                    view["rows"], view["status"])

        @app.callback(
            Output(self.cid("ticker"), "value"),
            Output(self.cid("tabs"), "value"),
            Input(self.cid("selected-symbol"), "data"),
            prevent_initial_call=True,
        )
        def _open_stock(symbol):
            from dash import no_update
            if not symbol:
                return no_update, no_update
            return symbol, "stock"

        @app.callback(
            Output(self.cid("headline"), "children"),
            Output(self.cid("payments-chart"), "figure"),
            Output(self.cid("yield-chart"), "figure"),
            Output(self.cid("price-chart"), "figure"),
            Output(self.cid("stock-status"), "children"),
            Input(self.cid("ticker"), "value"),
        )
        def _load_stock(ticker):
            import dividend_analysis as da
            from dashboards.figures import dividends as figs
            from dashboards.symbols import resolve_symbol

            blank = figs.empty_figure()
            if not ticker or not ticker.strip():
                return [], blank, blank, blank, "Pick a row in the Screener or type a ticker."
            raw = ticker.strip()
            try:
                conn = _connect()
                try:
                    symbol = resolve_symbol(conn, raw)
                    if symbol is None:
                        return [], blank, blank, blank, f"Unknown ticker {raw!r}."
                    data = da.load_stock_data(conn, symbol)
                finally:
                    conn.close()
            except Exception as exc:
                return [], blank, blank, blank, f"Error loading {raw}: {exc}"

            view = stock_view_data(data, symbol)
            headline = [_stat(label, value) for label, value in view["headline"]]
            return (
                headline,
                figs.payment_history_figure(data.dividends, view["totals"], symbol),
                figs.yield_history_figure(view["yield_history"], view["metrics"], symbol),
                figs.price_with_ex_dates_figure(data.closes, data.dividends, symbol),
                view["status"],
            )
