"""Figure factories for the Dividend Returns drill-down."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from dashboards.theme import (
    ACCENT,
    ACCENT_ALT,
    BORDER,
    NEGATIVE,
    POSITIVE,
    SERIES_PALETTE,
    TEXT_DIM,
    TEXT_MUTED,
    WARN,
    plotly_template,
)

SPECIAL_COLOUR = WARN


def empty_figure(message: str = "", height: int = 320) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(template=plotly_template(), height=height,
                      xaxis={"visible": False}, yaxis={"visible": False})
    if message:
        fig.add_annotation(text=message, showarrow=False,
                           font={"color": TEXT_MUTED, "size": 13})
    return fig


def payment_history_figure(divs: pd.DataFrame, totals: pd.DataFrame,
                           ticker: str) -> go.Figure:
    """Two rows: each payment by ex-date (specials highlighted), then
    calendar-year totals with year-on-year growth labels. Partial years
    (first in the data, and the current year) are hatched."""
    if divs.empty:
        return empty_figure(f"No dividend history for {ticker}.", height=520)

    fig = make_subplots(rows=2, cols=1, vertical_spacing=0.16, row_heights=[0.5, 0.5],
                        subplot_titles=("Payments by ex-date", "Calendar-year totals"))
    reg = divs[divs["dividend_type"] == "regular"]
    spec = divs[divs["dividend_type"] != "regular"]
    fig.add_trace(go.Bar(
        x=reg["ex_date"], y=reg["amount"], name="Regular", marker_color=ACCENT,
        hovertemplate="%{x|%Y-%m-%d}<br>$%{y:.4f}<extra>regular</extra>",
    ), row=1, col=1)
    if not spec.empty:
        fig.add_trace(go.Bar(
            x=spec["ex_date"], y=spec["amount"], name="Special", marker_color=SPECIAL_COLOUR,
            hovertemplate="%{x|%Y-%m-%d}<br>$%{y:.4f}<extra>special</extra>",
        ), row=1, col=1)

    if not totals.empty:
        patterns = ["/" if p else "" for p in totals["partial"]]
        labels = []
        for g, p in zip(totals["growth"], totals["partial"]):
            if p:
                labels.append("partial")
            elif g is None:
                labels.append("")
            else:
                labels.append(f"{g * 100:+.1f}%")
        colours = [NEGATIVE if (g is not None and g < 0) else ACCENT for g in totals["growth"]]
        fig.add_trace(go.Bar(
            x=totals["year"], y=totals["regular"], name="Regular total",
            marker={"color": colours, "pattern": {"shape": patterns, "fgcolor": TEXT_DIM}},
            text=labels, textposition="outside", textfont={"color": TEXT_MUTED, "size": 11},
            customdata=totals["payments"],
            hovertemplate="%{x}: $%{y:.4f} from %{customdata} payments<extra></extra>",
            showlegend=False,
        ), row=2, col=1)
        if totals["special"].sum() > 0:
            fig.add_trace(go.Bar(
                x=totals["year"], y=totals["special"], name="Special total",
                marker_color=SPECIAL_COLOUR, showlegend=False,
                hovertemplate="%{x}: special $%{y:.4f}<extra></extra>",
            ), row=2, col=1)
        fig.update_xaxes(dtick=1, row=2, col=1)

    fig.update_layout(template=plotly_template(), height=560, barmode="stack",
                      bargap=0.25, legend={"orientation": "h", "y": 1.08, "x": 0},
                      margin={"t": 70})
    fig.update_yaxes(tickprefix="$", row=1, col=1)
    fig.update_yaxes(tickprefix="$", row=2, col=1)
    for ann in fig.layout.annotations:
        ann.font = {"color": TEXT_MUTED, "size": 12}
    return fig


def yield_history_figure(history: pd.Series, yrange: dict, ticker: str) -> go.Figure:
    """Trailing-12-month yield over time with the last-5-year min–max band,
    the median, and today's percentile annotated."""
    history = history.dropna()
    if history.empty:
        return empty_figure(f"No price history for {ticker}.")
    fig = go.Figure()
    lo, hi, med = yrange.get("yield_min"), yrange.get("yield_max"), yrange.get("yield_median")
    if lo is not None and hi is not None:
        start = history.index[-1] - pd.DateOffset(years=5)
        x0 = max(start, history.index[0])
        fig.add_shape(type="rect", x0=x0, x1=history.index[-1], y0=lo, y1=hi,
                      fillcolor=ACCENT, opacity=0.08, line_width=0, layer="below")
        fig.add_shape(type="line", x0=x0, x1=history.index[-1], y0=med, y1=med,
                      line={"color": TEXT_DIM, "dash": "dash", "width": 1})
    fig.add_trace(go.Scatter(
        x=history.index, y=history.values, name="TTM yield", mode="lines",
        line={"color": ACCENT, "width": 1.6},
        hovertemplate="%{x|%Y-%m-%d}: %{y:.2%}<extra></extra>",
    ))
    pctl = yrange.get("yield_percentile")
    if pctl is not None:
        fig.add_annotation(
            x=history.index[-1], y=history.iloc[-1], xanchor="right", yanchor="bottom",
            text=f"{history.iloc[-1]:.2%} · {pctl:.0%} pctl of {yrange.get('yield_range_years')}y",
            showarrow=True, arrowcolor=TEXT_DIM, ax=-40, ay=-30,
            font={"color": TEXT_MUTED, "size": 12},
        )
    fig.update_layout(template=plotly_template(), height=340, showlegend=False,
                      yaxis={"tickformat": ".1%"}, margin={"t": 30},
                      title={"text": "Trailing-12-month yield (band: last 5 years' range, "
                                     "dashed: median)",
                             "font": {"size": 12, "color": TEXT_MUTED}, "x": 0.01})
    return fig


def event_path_figure(watchlist: pd.DataFrame, stock: pd.DataFrame | None,
                      stock_label: str | None, median_yield: float | None,
                      adjusted: bool) -> go.Figure:
    """Average price path around ex-dates (day 0), relative to the close the
    day before. Watchlist median with its inter-quartile band and mean;
    optional stock median overlay; a dotted line where a drop of exactly the
    median dividend would land."""
    if watchlist.empty:
        return empty_figure("No ex-date events with a full price window.", height=420)
    x = list(watchlist.index)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=x, y=watchlist["q75"], mode="lines", line={"width": 0},
                             hoverinfo="skip", showlegend=False))
    fig.add_trace(go.Scatter(x=x, y=watchlist["q25"], mode="lines", line={"width": 0},
                             fill="tonexty", fillcolor="rgba(122,162,247,0.12)",
                             name="Watchlist IQR", hoverinfo="skip"))
    fig.add_trace(go.Scatter(x=x, y=watchlist["median"], mode="lines+markers",
                             name="Watchlist median", line={"color": ACCENT, "width": 2},
                             marker={"size": 5},
                             hovertemplate="day %{x}: %{y:.2%}<extra>median</extra>"))
    fig.add_trace(go.Scatter(x=x, y=watchlist["mean"], mode="lines", name="Watchlist mean",
                             line={"color": ACCENT, "width": 1, "dash": "dash"},
                             hovertemplate="day %{x}: %{y:.2%}<extra>mean</extra>"))
    if stock is not None and not stock.empty:
        fig.add_trace(go.Scatter(x=list(stock.index), y=stock["median"], mode="lines+markers",
                                 name=f"{stock_label} median", line={"color": WARN, "width": 2},
                                 marker={"size": 5},
                                 hovertemplate="day %{x}: %{y:.2%}<extra>" + str(stock_label)
                                               + "</extra>"))
    fig.add_vline(x=0, line={"color": TEXT_DIM, "dash": "dot", "width": 1})
    fig.add_hline(y=0, line={"color": BORDER, "width": 1})
    if median_yield:
        fig.add_hline(y=-median_yield, line={"color": NEGATIVE, "dash": "dot", "width": 1},
                      annotation_text=f"drop of one median dividend ({median_yield:.2%})",
                      annotation_font={"color": TEXT_MUTED, "size": 11},
                      annotation_position="bottom left")
    what = "market-adjusted return" if adjusted else "return"
    fig.update_layout(
        template=plotly_template(), height=440, margin={"t": 40},
        legend={"orientation": "h", "y": 1.1, "x": 0},
        xaxis={"title": {"text": "trading days from ex-date (day 0 = first close on/after it)"},
               "dtick": 1, "zeroline": False},
        yaxis={"title": {"text": f"{what} vs close on day −1"}, "tickformat": ".1%"},
    )
    return fig


def payment_calendar_figure(calendar: pd.DataFrame) -> go.Figure:
    """Projected income per ex-date month, stacked by ticker."""
    if calendar.empty:
        return empty_figure("No projected payments (pick dividend payers).", height=340)
    fig = go.Figure()
    for i, (symbol, rows) in enumerate(calendar.groupby("symbol", sort=False)):
        fig.add_trace(go.Bar(
            x=rows["month"], y=rows["amount"], name=symbol,
            marker_color=SERIES_PALETTE[i % len(SERIES_PALETTE)],
            hovertemplate="%{x|%b %Y}: $%{y:,.2f}<extra>" + symbol + "</extra>",
        ))
    totals = calendar.groupby("month")["amount"].sum()
    fig.add_trace(go.Scatter(
        x=totals.index, y=totals.values, mode="text", text=[f"${v:,.0f}" for v in totals.values],
        textposition="top center", textfont={"color": TEXT_MUTED, "size": 11},
        showlegend=False, hoverinfo="skip",
    ))
    fig.update_layout(
        template=plotly_template(), barmode="stack", height=360, margin={"t": 40},
        legend={"orientation": "h", "y": 1.12, "x": 0},
        xaxis={"dtick": "M1", "tickformat": "%b %y"},
        yaxis={"tickprefix": "$", "title": {"text": "by ex-date month (estimated)"}},
    )
    return fig


def income_projection_figure(plain: pd.DataFrame, reinvested: pd.DataFrame) -> go.Figure:
    """Total yearly income, with and without reinvesting, plus position
    value (right axis)."""
    if plain.empty:
        return empty_figure("Nothing to project.", height=380)
    p = plain.groupby("year")[["income", "value"]].sum()
    r = reinvested.groupby("year")[["income", "value"]].sum()
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(go.Bar(x=p.index, y=p["income"], name="Income (spent)",
                         marker_color=ACCENT, opacity=0.85,
                         hovertemplate="year %{x}: $%{y:,.0f}<extra>income, spent</extra>"),
                  secondary_y=False)
    fig.add_trace(go.Bar(x=r.index, y=r["income"], name="Income (reinvested)",
                         marker_color=POSITIVE, opacity=0.85,
                         hovertemplate="year %{x}: $%{y:,.0f}<extra>income, reinvested</extra>"),
                  secondary_y=False)
    fig.add_trace(go.Scatter(x=p.index, y=p["value"], name="Value (spent)", mode="lines",
                             line={"color": ACCENT, "dash": "dot"},
                             hovertemplate="year %{x}: $%{y:,.0f}<extra>value, spent</extra>"),
                  secondary_y=True)
    fig.add_trace(go.Scatter(x=r.index, y=r["value"], name="Value (reinvested)", mode="lines",
                             line={"color": POSITIVE, "dash": "dot"},
                             hovertemplate="year %{x}: $%{y:,.0f}<extra>value, reinvested</extra>"),
                  secondary_y=True)
    fig.update_layout(template=plotly_template(), barmode="group", height=400, margin={"t": 40},
                      legend={"orientation": "h", "y": 1.12, "x": 0},
                      xaxis={"dtick": 1, "title": {"text": "year"}})
    fig.update_yaxes(tickprefix="$", title_text="annual income", secondary_y=False)
    fig.update_yaxes(tickprefix="$", title_text="position value", secondary_y=True,
                     showgrid=False)
    return fig


def total_return_figure(df: pd.DataFrame, highlight: str | None = None) -> go.Figure:
    """Per ticker: price return and dividend return stacked (simple), with a
    marker at the total with dividends reinvested. Sorted as given."""
    if df.empty:
        return empty_figure("No stocks with prices in this window.", height=460)
    x = list(df["symbol"])
    custom = df[["price_return", "dividend_return", "total_return", "total_return_reinvested",
                 "annualised_total", "dividends", "years"]].astype(float).to_numpy()
    hover = ("<b>%{x}</b><br>price %{customdata[0]:+.1%} · dividends %{customdata[1]:+.1%}"
             "<br>total %{customdata[2]:+.1%} (reinvested %{customdata[3]:+.1%}, "
             "%{customdata[4]:+.1%}/yr)<br>%{customdata[5]:.0f} dividends over "
             "%{customdata[6]:.1f} yrs<extra></extra>")
    price_colours = [NEGATIVE if v < 0 else ACCENT for v in df["price_return"]]
    fig = go.Figure()
    fig.add_trace(go.Bar(x=x, y=df["price_return"], name="Price", marker_color=price_colours,
                         customdata=custom, hovertemplate=hover))
    fig.add_trace(go.Bar(x=x, y=df["dividend_return"], name="Dividends",
                         marker_color=POSITIVE, customdata=custom, hovertemplate=hover))
    fig.add_trace(go.Scatter(x=x, y=df["total_return_reinvested"], mode="markers",
                             name="Total, reinvested",
                             marker={"symbol": "diamond", "size": 7, "color": WARN,
                                     "line": {"color": BORDER, "width": 1}},
                             customdata=custom, hovertemplate=hover))
    if highlight and highlight in x:
        fig.add_vrect(x0=x.index(highlight) - 0.5, x1=x.index(highlight) + 0.5,
                      fillcolor=TEXT_MUTED, opacity=0.12, line_width=0, layer="below")
    fig.update_layout(template=plotly_template(), barmode="relative", height=480,
                      margin={"t": 40, "b": 90}, bargap=0.2,
                      legend={"orientation": "h", "y": 1.1, "x": 0},
                      xaxis={"tickangle": -60, "tickfont": {"size": 10}},
                      yaxis={"tickformat": ".0%", "title": {"text": "return over the window"}})
    fig.add_hline(y=0, line={"color": TEXT_DIM, "width": 1})
    return fig


def price_with_ex_dates_figure(closes: pd.DataFrame, divs: pd.DataFrame,
                               ticker: str) -> go.Figure:
    """Daily close with a marker on each ex-date (hover: the amount)."""
    if closes.empty:
        return empty_figure(f"No price history for {ticker}.")
    c = closes.sort_values("date")
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=c["date"], y=c["close"], name="Close", mode="lines",
        line={"color": ACCENT_ALT, "width": 1.4},
        hovertemplate="%{x|%Y-%m-%d}: $%{y:.2f}<extra></extra>",
    ))
    if not divs.empty:
        # Snap each ex-date to the first close on or after it (ex-dates can
        # fall on a day with no bar, e.g. a late fetch or a holiday).
        ev = pd.merge_asof(divs.sort_values("ex_date"), c[["date", "close"]],
                           left_on="ex_date", right_on="date", direction="forward")
        ev = ev.dropna(subset=["close"])
        for kind, colour in (("regular", POSITIVE), ("special", SPECIAL_COLOUR)):
            sel = ev[(ev["dividend_type"] == "regular") == (kind == "regular")]
            if sel.empty:
                continue
            fig.add_trace(go.Scatter(
                x=sel["ex_date"], y=sel["close"], mode="markers", name=f"Ex-date ({kind})",
                marker={"color": colour, "size": 7, "symbol": "triangle-down",
                        "line": {"color": BORDER, "width": 1}},
                customdata=sel["amount"],
                hovertemplate="ex %{x|%Y-%m-%d}<br>$%{customdata:.4f}<extra></extra>",
            ))
    fig.update_layout(template=plotly_template(), height=340, margin={"t": 30},
                      legend={"orientation": "h", "y": 1.1, "x": 0},
                      yaxis={"tickprefix": "$"})
    return fig
