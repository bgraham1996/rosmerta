"""Dividend returns: analyse potential dividend returns across a watchlist.

Panels live in tabs under one shared controls row. This module currently has
the **Screener** tab: an AG Grid with one row per dividend payer (yield,
growth, streaks, payout/FCF cover, yield vs its own 5-year range, estimated
next ex-date). Later tabs (drill-down, ex-date behaviour, income projector,
total-return split) plug into the same layout; the screener's selected row is
published to the ``selected-symbol`` store for them.

All maths lives in ``dividend_analysis``; this module only shapes rows and
lays them out. Nothing touches the DB at import time, so the dashboard still
starts when Postgres is down.
"""
from __future__ import annotations

import math
from datetime import date, datetime
from typing import Optional

import dash_ag_grid as dag
from dash import Dash, Input, Output, dcc, html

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
            ]),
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
