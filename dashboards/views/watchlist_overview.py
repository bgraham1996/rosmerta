"""Watchlist overview: scrollable AG Grid table per watchlist.

Columns: ticker, latest quarterly net income, period end, 52-week ribbon,
latest close. The ribbon is a JS cell renderer drawing an inline SVG with
a neutral track from 52w low to 52w high and a marker at the latest close.
"""
from __future__ import annotations

import psycopg2
from dash import Dash, Input, Output, dcc, html

from dashboards.base import View
from dashboards.grids import (
    DEC2,
    MONEY_SHORT,
    TEXT_OR_DASH,
    make_grid,
    ribbon,
)
from dashboards.registry import register_view
from dashboards.theme import TEXT_MUTED
from db_config import get_db_config


# ── Watchlist names: fetched once at module import ───────────────────────
def _fetch_watchlist_names() -> list[str]:
    conn = psycopg2.connect(**get_db_config())
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT list_name FROM watchlist_members ORDER BY list_name"
            )
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def _watchlist_names_or_empty() -> list[str]:
    """Watchlist names, or ``[]`` when the DB is unreachable.

    Queried when the view is opened, not at import: an import-time query made
    the whole dashboard (and any test importing ``dashboards.views``) fail
    whenever Postgres was down.
    """
    try:
        return _fetch_watchlist_names()
    except Exception:
        return []


# ── Overview query ───────────────────────────────────────────────────────
_OVERVIEW_SQL = """
WITH wl AS (
    SELECT s.stock_id, s.symbol, s.name
    FROM watchlist_members wm
    JOIN stocks s ON s.stock_id = wm.stock_id
    WHERE wm.list_name = %s AND s.is_active = TRUE
),
price_window AS (
    SELECT stock_id,
           MIN(low)  AS week52_low,
           MAX(high) AS week52_high
    FROM price_hourly
    WHERE stock_id IN (SELECT stock_id FROM wl)
      AND timestamp >= NOW() - INTERVAL '52 weeks'
    GROUP BY stock_id
),
latest_price AS (
    SELECT DISTINCT ON (stock_id)
           stock_id, close AS latest_close
    FROM price_hourly
    WHERE stock_id IN (SELECT stock_id FROM wl)
    ORDER BY stock_id, timestamp DESC
),
latest_ni AS (
    SELECT DISTINCT ON (stock_id)
           stock_id, net_income, period_end
    FROM fundamentals
    WHERE stock_id IN (SELECT stock_id FROM wl)
      AND period_type != 'FY'
      AND net_income IS NOT NULL
    ORDER BY stock_id, period_end DESC
)
SELECT wl.symbol,
       wl.name,
       latest_ni.net_income,
       latest_ni.period_end,
       price_window.week52_low,
       price_window.week52_high,
       latest_price.latest_close
FROM wl
LEFT JOIN price_window ON price_window.stock_id = wl.stock_id
LEFT JOIN latest_price ON latest_price.stock_id = wl.stock_id
LEFT JOIN latest_ni    ON latest_ni.stock_id    = wl.stock_id
ORDER BY wl.symbol;
"""


def _fetch_overview(list_name: str) -> list[dict]:
    """Run the overview query and return a list of row dicts for AG Grid."""
    conn = psycopg2.connect(**get_db_config())
    try:
        with conn.cursor() as cur:
            cur.execute(_OVERVIEW_SQL, (list_name,))
            rows = cur.fetchall()
    finally:
        conn.close()

    out = []
    for symbol, name, net_income, period_end, w52_low, w52_high, latest_close in rows:
        out.append({
            "symbol": symbol,
            "name": name,
            "net_income": float(net_income) if net_income is not None else None,
            "period_end": period_end.isoformat() if period_end is not None else None,
            "week52_low": float(w52_low) if w52_low is not None else None,
            "week52_high": float(w52_high) if w52_high is not None else None,
            "latest_close": float(latest_close) if latest_close is not None else None,
        })
    return out


# ── Column definitions ───────────────────────────────────────────────────
def _column_defs() -> list[dict]:
    return [
        {
            "field": "symbol",
            "headerName": "Ticker",
            "pinned": "left",
            "width": 100,
            "sortable": True,
            "filter": True,
        },
        {
            "field": "name",
            "headerName": "Name",
            "width": 220,
            "sortable": True,
            "filter": True,
        },
        {
            "field": "net_income",
            "headerName": "Net income (latest Q)",
            "width": 170,
            "sortable": True,
            "type": "numericColumn",
            "valueFormatter": {"function": MONEY_SHORT},
        },
        {
            "field": "period_end",
            "headerName": "Period end",
            "width": 130,
            "sortable": True,
            "valueFormatter": {"function": TEXT_OR_DASH},
        },
        {
            "headerName": "52-week range",
            "width": 280,
            **ribbon("week52_low", "week52_high", "latest_close"),
        },
        {
            "field": "latest_close",
            "headerName": "Last",
            "width": 100,
            "sortable": True,
            "type": "numericColumn",
            "valueFormatter": {"function": DEC2},
        },
    ]


@register_view("watchlist_overview")
class WatchlistOverviewView(View):
    label = "Watchlist Overview"

    def layout(self) -> html.Div:
        names = _watchlist_names_or_empty()
        options = [{"label": n, "value": n} for n in names]
        default_value = names[0] if names else None

        return html.Div([
            # ── Controls row ─────────────────────────────────────────
            html.Div([
                html.Div([
                    html.Label("Watchlist"),
                    dcc.Dropdown(
                        id=self.cid("watchlist-selector"),
                        options=options,
                        value=default_value,
                        clearable=False,
                        style={"width": "260px"},
                    ),
                ], className="control-group"),
            ], className="controls-row"),

            # ── Status line ──────────────────────────────────────────
            html.Div(
                id=self.cid("status"),
                style={"marginBottom": "0.75rem", "color": TEXT_MUTED},
            ),

            # ── Grid panel ───────────────────────────────────────────
            html.Div([
                make_grid(self.cid("grid"), _column_defs(), "70vh"),
            ], className="panel"),
        ])

    def register_callbacks(self, app: Dash) -> None:
        @app.callback(
            Output(self.cid("grid"), "rowData"),
            Output(self.cid("status"), "children"),
            Input(self.cid("watchlist-selector"), "value"),
        )
        def _load(list_name):
            if not list_name:
                return [], "No watchlist selected."

            try:
                rows = _fetch_overview(list_name)
            except Exception as exc:
                return [], f"Error loading {list_name}: {exc}"

            return rows, f"{list_name}: {len(rows)} tickers."
