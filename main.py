"""
Rosmerta — Stock Analysis CLI
"""

import click
from rich.console import Console
from rich.table import Table
import os
from dotenv import load_dotenv
from db_config import get_db_config


load_dotenv()
email = os.getenv('email')
ib_flex_token = os.getenv('IB_FLEX_TOKEN')
ib_flex_trades_query_id = os.getenv('IB_FLEX_TRADES_QUERY_ID')



console = Console()

# Supported IB bar sizes for the --bar-size options. Kept as a literal (rather
# than importing price_retrival.ib_api.SUPPORTED_BAR_SIZES, which would eagerly
# pull ib_insync at CLI startup) — the fetcher re-validates as the backstop.
BAR_SIZES = ('1 min', '5 mins', '15 mins', '30 mins', '1 hour', '1 day')
#: Sizes the gap check and the futures commands handle (daily bars are for FX so far).
INTRADAY_BAR_SIZES = BAR_SIZES[:-1]



@click.group()
@click.version_option(package_name='rosmerta', prog_name='rosmerta')
@click.option('-v', '--verbose', is_flag=True, help='Log at DEBUG (console and log file).')
@click.option('--log-level', default=None, metavar='LEVEL',
              help='Console log level (DEBUG, INFO, WARNING, ERROR). '
                   'Default: ROSMERTA_LOG_LEVEL or INFO.')
@click.option('--no-log-file', is_flag=True,
              help='Skip the rotating log file (ROSMERTA_LOG_DIR/rosmerta.log).')
def cli(verbose, log_level, no_log_file):
    """Rosmerta — stock analysis and position management."""
    from utils.logs import setup_logging
    try:
        setup_logging(level=log_level, verbose=verbose, log_file=not no_log_file)
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint='--log-level')



# ─── Start Dashboard ────────────────────────────────────---
@cli.command()
@click.option("--port", default=8050, type=int, help="Port to bind the dashboard server.")
@click.option("--host", default="127.0.0.1", help="Host to bind. Use 0.0.0.0 to expose on the LAN.")
@click.option("--debug", is_flag=True, help="Run Dash in debug mode (auto-reload, dev tools).")
def dashboard(host: str, port: int, debug: bool) -> None:
    """Launch the Rosmerta dashboard."""
    from dashboards.app import run
    run(host=host, port=port, debug=debug)



# ─── Fetch command group ────────────────────────────────────
@cli.group()
def fetch():
    """Fetch data from external sources (IB, SEC EDGAR)."""
    pass


@fetch.command('price')
@click.argument('ticker')
@click.option('--start', '-s', default=None,
              help='Start date (YYYY-MM-DD). Omit to continue from the last stored bar.')
@click.option('--end', '-e', default=None, help='End date (YYYY-MM-DD). Omit for up to today.')
@click.option('--exchange', default='SMART', help='IB exchange routing (default: SMART)')
@click.option('--currency', default='USD', help='Contract currency (default: USD)')
@click.option('--bar-size', default='1 hour', type=click.Choice(BAR_SIZES),
              help='Bar size / timeframe (default: 1 hour)')
@click.option('--no-db', is_flag=True, help='Skip database storage')
def fetch_price(ticker, start, end, exchange, currency, bar_size, no_db):
    """Fetch price bars from Interactive Brokers at the given bar size.

    Without --start it continues from the last stored bar at that bar size
    (a ticker with none backfills from 2020, or a recent window for
    sub-hourly sizes). Give --start to backfill or repair a range.

    Example: rosmerta fetch price AAPL
    Example: rosmerta fetch price AAPL --start 2024-01-01 --end 2024-03-31
    Example: rosmerta fetch price AAPL -s 2026-10-20 -e 2026-10-24 --bar-size '1 min'
    """
    from price_retrival.ib_api import IBStockDataFetcher
    from price_retrival.bulk_fetch import incremental_starts, tomorrow

    ticker = ticker.upper()
    db_config = get_db_config(no_db)

    note = ""
    if start is None:
        if no_db:
            raise click.UsageError(
                "--start is required with --no-db (there are no stored bars to continue from)")
        import psycopg2
        conn = psycopg2.connect(**db_config)
        try:
            start = incremental_starts(conn, [ticker], bar_size)[ticker]
        finally:
            conn.close()
        note = " [dim](incremental: from the last stored bar)[/dim]"
    end = end or tomorrow()

    console.print(f"[cyan]Fetching {bar_size} bars for {ticker}[/cyan] ({start} → {end}){note}")

    with IBStockDataFetcher(
        host='127.0.0.1',
        port=4001,
        db_config=db_config,
    ) as fetcher:
        df = fetcher.get_hourly_bars(
            ticker, start, end,
            exchange=exchange,
            currency=currency,
            save_to_db=not no_db,
            bar_size=bar_size,
        )

    if df is None and fetcher.last_error:
        console.print(f"[red]✗ Could not fetch {ticker}: {fetcher.last_error}[/red]")
        raise SystemExit(1)
    if df is None or df.empty:
        console.print(f"[yellow]IB has no bars for {ticker} in that window[/yellow]")
        return
    if fetcher.last_rebase:
        console.print(f"[yellow]{fetcher.last_rebase}[/yellow]")

    # Summary table
    table = Table(title=f"{ticker} — {bar_size} Bars")
    table.add_column("Metric", style="cyan")
    table.add_column("Value", style="green")

    table.add_row("Bars fetched", str(len(df)))
    table.add_row("Date range", f"{df['date'].min()} → {df['date'].max()}")
    table.add_row("Open (first)", f"{df.iloc[0]['open']:.2f}")
    table.add_row("Close (last)", f"{df.iloc[-1]['close']:.2f}")
    table.add_row("High (max)", f"{df['high'].max():.2f}")
    table.add_row("Low (min)", f"{df['low'].min():.2f}")
    table.add_row("Total volume", f"{df['volume'].sum():,.0f}")

    console.print(table)

    if not no_db:
        console.print("[green]✓ Saved to database[/green]")
    else:
        console.print("[yellow]Database storage skipped (--no-db)[/yellow]")


@fetch.command('fundamentals')
@click.argument('ticker')
@click.option('--start', '-s', default=None, help='Start date (YYYY-MM-DD). Omit for all available.')
@click.option('--end', '-e', default=None, help='End date (YYYY-MM-DD). Omit for up to present.')
@click.option('--no-db', is_flag=True, help='Skip database storage')
def fetch_fundamentals(ticker, start, end, no_db):
    """Fetch fundamental data from SEC EDGAR.

    Example: rosmerta fetch fundamentals PFE --start 2020-01-01 --end 2024-12-31
    """
    from price_retrival.edgar_api import EdgarFundamentalsFetcher

    ticker = ticker.upper()
    date_range = ""
    if start and end:
        date_range = f" ({start} → {end})"
    elif start:
        date_range = f" (from {start})"
    elif end:
        date_range = f" (up to {end})"

    console.print(f"[cyan]Fetching fundamentals for {ticker}[/cyan]{date_range}")

    db_config = get_db_config(no_db)

    with EdgarFundamentalsFetcher(
        db_config=db_config,
        user_agent=email,
    ) as fetcher:

        # Resolve and display CIK
        company_info = fetcher.resolve_ticker(ticker)
        if not company_info:
            console.print(f"[red]Ticker '{ticker}' not found in SEC company list[/red]")
            return

        console.print(
            f"  Resolved to [bold]{company_info['name']}[/bold] "
            f"(CIK: {company_info['cik']})"
        )

        records = fetcher.get_fundamentals(
            ticker,
            start_date=start,
            end_date=end,
            save_to_db=not no_db,
        )
        save_ok = fetcher.last_save_ok

    if not records:
        console.print(f"[red]No fundamental data found for {ticker}[/red]")
        return

    # Summary table
    table = Table(title=f"{ticker} — Fundamentals ({len(records)} periods)")
    table.add_column("Period", style="cyan")
    table.add_column("Revenue", justify="right", style="green")
    table.add_column("Net Income", justify="right", style="green")
    table.add_column("R&D", justify="right", style="green")
    table.add_column("Gross Margin", justify="right", style="yellow")
    table.add_column("Net Margin", justify="right", style="yellow")

    for r in records:
        period = f"{r['period_type']} {r['fiscal_year']} ({r['period_end']})"
        revenue = f"{r['revenue']:,.0f}" if r.get('revenue') else "—"
        net_inc = f"{r['net_income']:,.0f}" if r.get('net_income') else "—"
        rd = f"{r['research_and_development']:,.0f}" if r.get('research_and_development') else "—"
        gm = f"{r['gross_margin']:.1%}" if r.get('gross_margin') else "—"
        nm = f"{r['net_margin']:.1%}" if r.get('net_margin') else "—"
        table.add_row(period, revenue, net_inc, rd, gm, nm)

    console.print(table)

    if no_db:
        console.print("[yellow]Database storage skipped (--no-db)[/yellow]")
    elif save_ok:
        console.print("[green]✓ Saved to database[/green]")
    else:
        console.print("[red]✗ Database save failed and was rolled back — "
                      "nothing stored (see the error above).[/red]")


@fetch.command('dividends')
@click.argument('ticker')
@click.option('--start', '-s', default=None,
              help='Start date (YYYY-MM-DD). Omit for all available.')
@click.option('--end', '-e', default=None,
              help='End date (YYYY-MM-DD). Omit for up to present.')
@click.option('--exchange', default='SMART', help='IB exchange routing (default: SMART)')
@click.option('--currency', default='USD', help='Contract currency (default: USD)')
@click.option('--no-db', is_flag=True, help='Skip database storage')
def fetch_dividends(ticker, start, end, exchange, currency, no_db):
    """Fetch dividend history (ex-date + amount) from IB.
 
    Derived from IB's daily adjusted vs unadjusted closes (default: last
    10 years). Needs IB Gateway. No pay or declaration dates.
 
    Example: rosmerta fetch dividends PFE --start 2018-01-01
    Example: rosmerta fetch dividends NVO --no-db
    """
    from price_retrival.dividends_api import get_dividends
 
    ticker = ticker.upper()
    date_range = ""
    if start and end:
        date_range = f" ({start} → {end})"
    elif start:
        date_range = f" (from {start})"
    elif end:
        date_range = f" (up to {end})"
 
    console.print(f"[cyan]Fetching dividends for {ticker}[/cyan]{date_range}")
 
    db_config = get_db_config(no_db)
 
    try:
        records, source = get_dividends(
            ticker=ticker,
            db_config=db_config,
            start_date=start,
            end_date=end,
            exchange=exchange,
            currency=currency,
            save_to_db=not no_db,
        )
    except Exception as e:
        console.print(f"[red]Dividend fetch failed for {ticker}: {e}[/red]")
        raise SystemExit(1)
 
    if not records:
        console.print(f"[red]No dividend data found for {ticker}[/red]")
        return
 
    # Source label
    source_label = {
        'ib_adjusted': '[blue]IB (derived from adjusted prices)[/blue]',
    }.get(source, source)
    console.print(f"  Source: {source_label}")
 
    # Summary table
    table = Table(title=f"{ticker} — Dividends ({len(records)} payments)")
    table.add_column("Ex-date", style="cyan")
    table.add_column("Pay date", style="dim")
    table.add_column("Amount", justify="right", style="green")
    table.add_column("Type", style="yellow")
    table.add_column("Source", style="dim")
 
    for r in records:
        ex_date = r.ex_date.strftime('%Y-%m-%d')
        pay = r.pay_date.strftime('%Y-%m-%d') if r.pay_date else '—'
        amount = f"{float(r.amount):.4f} {r.currency}"
        table.add_row(ex_date, pay, amount, r.dividend_type, r.source)
 
    console.print(table)
 
    # Quick stats
    total = sum(float(r.amount) for r in records)
    n_special = sum(1 for r in records if r.dividend_type == 'special')
 
    console.print(
        f"\n[bold]Total per share:[/bold] {total:.4f}"
        + (f"  ([yellow]{n_special} special[/yellow])" if n_special else "")
    )
 
    if not no_db:
        console.print("[green]✓ Saved to database[/green]")
        console.print("[dim]Ticker added to 'dividends' watchlist[/dim]")
    else:
        console.print("[yellow]Database storage skipped (--no-db)[/yellow]")


@fetch.command('trades')
@click.option('--start', '-s', default=None,
              help='Start date (YYYY-MM-DD). Filters the report; omit for all.')
@click.option('--end', '-e', default=None,
              help='End date (YYYY-MM-DD). Filters the report; omit for all.')
@click.option('--no-db', is_flag=True, help='Skip database storage')
@click.option('--file', 'files', multiple=True, type=click.Path(exists=True, dir_okay=False),
              help='Load a Flex XML report saved from the IB portal instead of '
                   'requesting one (repeatable). No Flex token used.')
def fetch_trades(start, end, no_db, files):
    """Fetch executed trades from IB via the Flex Web Service.

    Pulls the Trades history from a saved IB Flex Query (no Gateway needed)
    and stores stock executions into the transaction + trade tables, with
    their commissions. When the report has a Cash Transactions section,
    dividends, payments in lieu and withholding tax go into cash_transaction.
    Re-running is safe: stored trades and cash rows are skipped, and stored
    trades missing a commission get it filled in.
    Requires IB_FLEX_TOKEN and IB_FLEX_TRADES_QUERY_ID in .env (not for --file).

    \b
    Example: rosmerta fetch trades
    Example: rosmerta fetch trades --start 2024-01-01 --end 2024-12-31
    Example: rosmerta fetch trades --file ~/Downloads/flex_2024.xml
    """
    from price_retrival.trades_api import IBTradesFetcher, load_report_file

    if files:
        db_config = get_db_config(no_db)
        for path in files:
            console.print(f"[cyan]Loading saved Flex report[/cyan] {path}")
            try:
                report = load_report_file(path)
            except Exception as e:
                console.print(f"[red]✗ Can't read {path}: {e}[/red]")
                continue
            with IBTradesFetcher(token=None, query_id=None, db_config=db_config) as fetcher:
                df, summary = fetcher.get_trades(start, end, save_to_db=not no_db,
                                                 report=report)
            _print_trade_ingest(df, summary, no_db)
        return

    if not ib_flex_token or not ib_flex_trades_query_id:
        console.print(
            "[red]Missing Flex credentials.[/red] Set IB_FLEX_TOKEN and "
            "IB_FLEX_TRADES_QUERY_ID in .env."
        )
        return

    date_range = ""
    if start and end:
        date_range = f" ({start} → {end})"
    elif start:
        date_range = f" (from {start})"
    elif end:
        date_range = f" (up to {end})"

    console.print(f"[cyan]Fetching trades from IB Flex[/cyan]{date_range}")

    db_config = get_db_config(no_db)

    with IBTradesFetcher(
        token=ib_flex_token,
        query_id=ib_flex_trades_query_id,
        db_config=db_config,
    ) as fetcher:
        df, summary = fetcher.get_trades(start, end, save_to_db=not no_db)
        if df is None and fetcher.last_error:
            console.print(f"[red]{fetcher.last_error}[/red]")

    _print_trade_ingest(df, summary, no_db)


def _print_trade_ingest(df, summary, no_db):
    """Shared output for `fetch trades` (Web Service or --file)."""
    if df is None or df.empty:
        console.print("[red]No trades retrieved.[/red]")
        return

    console.print(f"  Downloaded [bold]{len(df)}[/bold] trade rows")

    if summary is not None:
        table = Table(title="Trade ingest")
        table.add_column("Outcome", style="cyan")
        table.add_column("Count", justify="right", style="green")
        table.add_row("Inserted", str(summary['inserted']))
        table.add_row("Skipped (duplicate)", str(summary['skipped_duplicate']))
        table.add_row("Skipped (non-stock)", str(summary['skipped_non_stock']))
        table.add_row("Errors", str(summary['errors']))
        table.add_row("Commissions filled in", str(summary.get('commission_backfilled', 0)))
        if 'cash_inserted' in summary:
            table.add_row("Cash rows inserted", str(summary['cash_inserted']))
            table.add_row("Cash rows already stored", str(summary['cash_skipped']))
        console.print(table)
        if summary.get('cash_error'):
            console.print("[red]✗ Trades saved, but saving cash transactions failed and was "
                          "rolled back (see the error above).[/red]")
        console.print("[green]✓ Saved to database[/green]")
    elif no_db:
        console.print("[yellow]Database storage skipped (--no-db)[/yellow]")
    else:
        # get_trades returns summary=None when the DB save failed and was
        # rolled back; don't report that as a deliberate --no-db skip.
        console.print("[red]✗ Database save failed and was rolled back — "
                      "nothing stored (see the error above).[/red]")


# ─── Portfolio command ──────────────────────────────────────
@cli.command('portfolio')
@click.option('--db', 'from_db', is_flag=True,
              help='Show the book derived from stored trades (FIFO, P&L with fees, dividends)')
@click.option('--reconcile', is_flag=True,
              help='With --db: compare derived holdings with live IB positions (needs Gateway)')
@click.option('--as-of', default=None, help='With --db: evaluate the book at YYYY-MM-DD')
@click.option('--currency', default=None, metavar='CCY',
              help='With --db: also show the book in this currency, with P&L split into the '
                   'price and FX effects (default: ROSMERTA_BASE_CURRENCY, else USD; with an '
                   'all-USD book that adds nothing, so pass e.g. GBP to see it).')
def portfolio(from_db, reconcile, as_of, currency):
    """Show current IB portfolio positions (or, with --db, the derived book).

    Example: rosmerta portfolio
    Example: rosmerta portfolio --db --reconcile
    Example: rosmerta portfolio --db --currency GBP
    """
    if from_db:
        _portfolio_from_db(reconcile, as_of, currency)
        return
    from price_retrival.portfolio import fetch_portfolio

    console.print("[cyan]Fetching portfolio from Interactive Brokers…[/cyan]\n")

    positions = fetch_portfolio(host='127.0.0.1', port=4001)

    if not positions:
        console.print("[yellow]No positions found (or could not connect to IB).[/yellow]")
        return

    # ── Build summary table ─────────────────────────────────
    table = Table(title="Portfolio Positions")
    table.add_column("Symbol", style="cyan bold")
    table.add_column("Type", style="dim")
    table.add_column("Qty", justify="right")
    table.add_column("Avg Cost", justify="right", style="dim")
    table.add_column("Mkt Price", justify="right")
    table.add_column("Mkt Value", justify="right")
    table.add_column("Unrealised P&L", justify="right")
    table.add_column("Realised P&L", justify="right")
    table.add_column("Currency", style="dim")

    total_value = 0.0
    total_unrealised = 0.0
    total_realised = 0.0

    for p in positions:
        # Colour P&L
        upnl = p['unrealised_pnl']
        rpnl = p['realised_pnl']
        upnl_style = "green" if upnl >= 0 else "red"
        rpnl_style = "green" if rpnl >= 0 else "red"

        table.add_row(
            p['symbol'],
            p['sec_type'],
            f"{p['position']:,.0f}",
            f"{p['avg_cost']:,.2f}",
            f"{p['market_price']:,.2f}",
            f"{p['market_value']:,.2f}",
            f"[{upnl_style}]{upnl:+,.2f}[/{upnl_style}]",
            f"[{rpnl_style}]{rpnl:+,.2f}[/{rpnl_style}]",
            p['currency'],
        )

        total_value += p['market_value']
        total_unrealised += upnl
        total_realised += rpnl

    console.print(table)

    # ── Totals ──────────────────────────────────────────────
    unrealised_style = "green" if total_unrealised >= 0 else "red"
    realised_style = "green" if total_realised >= 0 else "red"

    console.print(
        f"\n[bold]Total market value:[/bold]  {total_value:>12,.2f}"
    )
    console.print(
        f"[bold]Unrealised P&L:[/bold]     "
        f"[{unrealised_style}]{total_unrealised:>+12,.2f}[/{unrealised_style}]"
    )
    console.print(
        f"[bold]Realised P&L:[/bold]       "
        f"[{realised_style}]{total_realised:>+12,.2f}[/{realised_style}]"
    )


def _fmt_money(v, signed=True):
    import math
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "—"
    style = "green" if v >= 0 else "red"
    return f"[{style}]{v:+,.2f}[/{style}]" if signed else f"{v:,.2f}"


def _portfolio_from_db(reconcile, as_of, currency=None):
    """`portfolio --db`: the book derived from `trade` (data_models.portfolio)."""
    import math
    import psycopg2
    import pandas as pd
    from data_models.fx import base_currency
    from data_models.portfolio import Portfolio, reconcile as reconcile_positions

    base = (currency or base_currency()).upper()
    show_base, bs, hb, closed_b, natives = False, None, None, None, []
    conn = psycopg2.connect(**get_db_config())
    try:
        conn.set_session(readonly=True)
        p = Portfolio(conn, as_of=as_of, base=base)
        s = p.summary()
        h = p.get_holdings()
        realized = p.realized_pl(by='symbol')
        stats = p.get_performance_stats()
        unmatched = p.get_unmatched()
        received = p.get_dividends_received()
        natives = sorted({(c or 'USD').upper() for c in p.get_currencies().values()})
        show_base = bool(natives) and natives != [base]
        if show_base:
            try:
                bs = p.base_summary()
                hb = p.get_holdings_base()
                closed_b = p.get_lots_base()[1]
            except KeyError as e:
                console.print(f"[yellow]No {base} view: {e.args[0] if e.args else e}[/yellow]")
                show_base = False
    finally:
        conn.close()

    note = ("Price P&L is gross; commissions are shown as fees, with net beside them. "
            "Dividends: entitled income (per-share history) and cash received.")
    if s['fees_missing']:
        note += (f" [yellow]{s['fees_missing']} lot(s)/slice(s) have no stored commission, "
                 "so fee totals leave them out.[/yellow]")
    console.print(f"[bold]Book derived from {s['trades']} trades[/bold] "
                  f"(FIFO, as of {s['as_of']:%Y-%m-%d %H:%M} UTC). {note}\n")

    table = Table(title="Open holdings")
    for col, just in (("Symbol", "left"), ("Qty", "right"), ("Avg cost", "right"),
                      ("Last close", "right"), ("Bar (UTC)", "left"), ("Mkt value", "right"),
                      ("Unrealised", "right"), ("Unreal. %", "right"), ("Dividends", "right"),
                      ("Lots", "right")):
        table.add_column(col, justify=just)
    for r in h.itertuples(index=False):
        missing = r.price_missing
        table.add_row(
            f"[cyan bold]{r.symbol}[/cyan bold]", f"{r.qty:,.0f}", f"{r.avg_cost:,.2f}",
            "[yellow]no price[/yellow]" if missing else f"{r.last_close:,.2f}",
            "—" if missing else f"{pd.Timestamp(r.last_bar_ts):%Y-%m-%d %H:%M}",
            "—" if missing else f"{r.market_value:,.2f}",
            _fmt_money(None if missing else r.unrealized),
            "—" if missing else f"{r.unrealized_pct * 100:+.1f}%",
            f"{r.dividends:,.2f}", str(r.lots))
    console.print(table)

    rt = Table(title="Closed (realised, by symbol)")
    for col in ("Symbol", "Slices", "Shares", "Cost", "Realised", "Fees", "Net", "Dividends",
                "Return", "Net return", "Total return"):
        rt.add_column(col, justify="left" if col == "Symbol" else "right")
    for r in realized.itertuples(index=False):
        no_fee = math.isnan(r.fees)
        rt.add_row(f"[cyan]{r.symbol}[/cyan]", str(r.slices), f"{r.shares:,.0f}",
                   f"{r.cost:,.2f}", _fmt_money(r.realized),
                   "—" if no_fee else f"{r.fees:,.2f}",
                   "—" if no_fee else _fmt_money(r.realized_net), f"{r.dividends:,.2f}",
                   f"{r.return_pct * 100:+.1f}%",
                   "—" if no_fee else f"{r.net_return_pct * 100:+.1f}%",
                   f"{r.total_return_pct * 100:+.1f}%")
    console.print(rt)

    if len(received) and (received['received'].abs().sum() or received['entitled'].sum()):
        dt = Table(title="Dividends: cash received vs entitled")
        for col in ("Symbol", "Payments", "Received", "Withheld", "Net", "Entitled",
                    "Difference"):
            dt.add_column(col, justify="left" if col == "Symbol" else "right")
        for r in received.itertuples(index=False):
            dt.add_row(f"[cyan]{r.symbol}[/cyan]", str(r.payments), f"{r.received:,.2f}",
                       f"{r.withholding:,.2f}", f"{r.net:,.2f}", f"{r.entitled:,.2f}",
                       _fmt_money(r.difference))
        console.print(dt)

    if stats.get('slices'):
        console.print(
            f"[bold]Closed trades:[/bold] {stats['slices']} slices over {stats['symbols']} "
            f"symbols · win rate {stats['win_rate'] * 100:.0f}% ({stats['wins']}W/{stats['losses']}L)"
            f" · payoff {'—' if math.isnan(stats['payoff_ratio']) else f'{stats['payoff_ratio']:.2f}'}"
            f" · median hold {stats['median_hold_days']:.0f} days · best {stats['best']}, "
            f"worst {stats['worst']}")
    console.print(
        f"[bold]Totals:[/bold] realised {_fmt_money(s['realized'])} · fees "
        f"{s['fees']:,.2f} · net {_fmt_money(s['realized_net'])} · unrealised "
        f"{_fmt_money(s['unrealized'])} (buy fees on open lots {s['open_fees']:,.2f}) · "
        f"dividends entitled {s['dividends']:,.2f}, received {s['dividends_received']:,.2f} "
        f"(withheld {s['withholding']:,.2f}) · market value "
        f"{s['market_value']:,.2f} on cost {s['cost_basis']:,.2f}")

    if show_base:
        _print_base_book(bs, hb, closed_b, natives)

    if s['unmatched_sells']:
        gaps = ', '.join(f"{r.symbol} {r.qty:,.0f} ({pd.Timestamp(r.dt):%Y-%m-%d})"
                         for r in unmatched.itertuples(index=False))
        console.print(f"[yellow]⚠ {s['unmatched_sells']} sell(s) have no earlier buy in the "
                      f"trade history (bought before it starts), so realised P&L leaves them "
                      f"out: {gaps}[/yellow]")
    if s['unpriced']:
        console.print(f"[yellow]⚠ No stored prices for: {', '.join(s['unpriced'])} "
                      "(unrealised shown as —, not 0)[/yellow]")

    if reconcile:
        from price_retrival.portfolio import fetch_portfolio
        live = fetch_portfolio(host='127.0.0.1', port=4001)
        if not live:
            console.print("[red]Reconcile: could not read IB positions (is the Gateway up?)[/red]")
            return
        ib = pd.DataFrame([{'symbol': x['symbol'], 'qty': float(x['position'])}
                           for x in live if x.get('sec_type', 'STK') == 'STK'])
        rec = reconcile_positions(h, ib)
        ct = Table(title="Reconcile: derived holdings vs live IB positions (quantities only)")
        for col in ("Symbol", "Derived", "IB", "Difference", "Status"):
            ct.add_column(col, justify="left" if col in ("Symbol", "Status") else "right")
        for r in rec.itertuples(index=False):
            style = "green" if r.status == 'match' else "yellow"
            ct.add_row(r.symbol, f"{r.derived_qty:,.0f}", f"{r.ib_qty:,.0f}",
                       f"{r.difference:+,.0f}", f"[{style}]{r.status}[/{style}]")
        console.print(ct)
        n_ok = int((rec['status'] == 'match').sum())
        console.print(f"{n_ok} of {len(rec)} symbols match. 'more in IB' usually means shares "
                      "bought before the trade history starts (design decision 3).")


def _print_base_book(bs, hb, closed_b, natives):
    """The `portfolio --db --currency` section: holdings and closed P&L in base,
    split into price and FX effects (design cross-currency.md D4)."""
    import math
    base = bs['base']

    def m(v):
        return "—" if v is None or (isinstance(v, float) and math.isnan(v)) else _fmt_money(v)

    console.print(f"\n[bold]In {base}[/bold] (the tables above are in {', '.join(natives)}). "
                  "Buys at the rate at the trade, sells at the rate at the sale, holdings at "
                  "the rate at their price. Price effect + FX effect = P&L.")
    t = Table(title=f"Open holdings in {base}")
    for col in ("Symbol", "Cost", "Mkt value", "Unrealised", "Unreal. %", "Price effect",
                "FX effect", "Rate now"):
        t.add_column(col, justify="left" if col == "Symbol" else "right")
    for r in hb.itertuples(index=False):
        flag = " [yellow](no rate)[/yellow]" if r.rate_missing else ""
        pct = r.unrealized_pct_base
        t.add_row(f"[cyan bold]{r.symbol}[/cyan bold]{flag}", m(r.cost_basis_base),
                  m(r.market_value_base), m(r.unrealized_base),
                  "—" if pct is None or math.isnan(pct) else f"{pct * 100:+.1f}%",
                  m(r.price_effect), m(r.fx_effect),
                  "—" if math.isnan(r.rate_now) else f"{r.rate_now:.4f}")
    console.print(t)
    if len(closed_b):
        def tot(x):
            return x.sum(min_count=len(x))
        g = closed_b.groupby('symbol').agg(
            cost=('cost_base', tot), realized=('realized_base', tot),
            price=('price_effect', tot), fx=('fx_effect', tot),
            fees=('fees_base', tot), net=('realized_net_base', tot)).reset_index()
        rt = Table(title=f"Closed (realised, by symbol) in {base}")
        for col in ("Symbol", "Cost", "Realised", "Price effect", "FX effect", "Fees", "Net"):
            rt.add_column(col, justify="left" if col == "Symbol" else "right")
        for r in g.itertuples(index=False):
            rt.add_row(f"[cyan]{r.symbol}[/cyan]", m(r.cost), m(r.realized), m(r.price),
                       m(r.fx), m(r.fees), m(r.net))
        console.print(rt)
    console.print(
        f"[bold]Totals in {base}:[/bold] unrealised {m(bs['unrealized'])} (price "
        f"{m(bs['unrealized_price'])}, FX {m(bs['unrealized_fx'])}) · realised "
        f"{m(bs['realized'])} (price {m(bs['realized_price'])}, FX {m(bs['realized_fx'])}) · "
        f"fees {m(bs['fees'])} · net {m(bs['realized_net'])} · dividends received "
        f"{m(bs['dividends_received'])} (withheld {m(bs['withholding'])}) · market value "
        f"{m(bs['market_value'])} on cost {m(bs['cost_basis'])}")
    gaps = []
    if bs['rate_missing']:
        gaps.append(f"holdings {', '.join(bs['rate_missing'])}")
    if bs['closed_rate_missing']:
        gaps.append(f"{bs['closed_rate_missing']} closed slice(s)")
    if bs['cash_rate_missing']:
        gaps.append(f"{bs['cash_rate_missing']} cash row(s)")
    if gaps:
        console.print(f"[yellow]⚠ No FX rate for {'; '.join(gaps)} (shown as —, not converted "
                      "at 1.0). Stored FX starts 2016 (daily) / 2020 (hourly).[/yellow]")


# ─── Score command ──────────────────────────────────────────
def _parse_weights(spec):
    """'value=40,momentum=30,growth=30' → dict (validated by normalise_weights)."""
    if not spec:
        return None
    out = {}
    for part in spec.split(','):
        key, sep, val = part.partition('=')
        if not sep:
            raise click.BadParameter(f"expected pillar=number, got {part!r}", param_hint='--weights')
        try:
            out[key.strip()] = float(val)
        except ValueError:
            raise click.BadParameter(f"{val!r} is not a number", param_hint='--weights')
    return out


# ─── Feature sets (read-only) ───────────────────────────────
@cli.group()
def features():
    """Feature sets for ML: list, inspect and build them (read-only)."""


_SET_DATES = [
    click.option('--as-of', type=click.DateTime(['%Y-%m-%d']), default=None,
                 help='Use only what was known at this day\'s close (default: all data)'),
    click.option('--start', '-s', type=click.DateTime(['%Y-%m-%d']), default=None,
                 help='First row date (features still warm up on earlier data)'),
]


def _set_dates(fn):
    for option in reversed(_SET_DATES):
        fn = option(fn)
    return fn


def _feature_set(name):
    from features import get_set
    try:
        return get_set(name)
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint='SET_NAME')


def _build_features(feature_set, as_of, start, min_coverage=0.0):
    """``(matrix, coverage)`` from the stored data, on a read-only connection."""
    import psycopg2
    from features import build
    with console.status(f"Building {feature_set.name}…"):
        conn = psycopg2.connect(**get_db_config())
        try:
            conn.set_session(readonly=True)
            matrix, coverage = build(conn, feature_set, as_of=as_of, start=start,
                                     min_coverage=min_coverage)
        except ValueError as exc:
            raise click.ClickException(str(exc))
        finally:
            conn.close()
    if matrix.empty:
        raise click.ClickException('No rows match those options.')
    return matrix, coverage


def _print_matrix_summary(feature_set, matrix):
    dates = matrix.index.get_level_values('date')
    complete = matrix.notna().all(axis=1)
    last = complete.xs(dates.max(), level='date')
    console.print(f"[bold]{feature_set.name}[/bold] ({feature_set.fingerprint}): "
                  f"{len(matrix):,} {feature_set.rows} rows × {matrix.shape[1]} features, "
                  f"{matrix.index.get_level_values('symbol').nunique()} stocks, "
                  f"{dates.min():%Y-%m-%d} → {dates.max():%Y-%m-%d}")
    console.print(f"Rows with every feature: {complete.mean():.0%}; "
                  f"on {dates.max():%Y-%m-%d}: {int(last.sum())} of {len(last)} stocks")


def _share(value):
    style = 'green' if value >= 0.95 else 'yellow' if value >= 0.5 else 'red'
    return f"[{style}]{value:.0%}[/{style}]"


@features.command('list')
def features_list():
    """Registered features and named sets (no database needed).

    Any indicator that doesn't look ahead can be a feature too.
    """
    from rich.markup import escape
    import indicators
    from features import list_features, list_sets
    from features.registry import TIMEFRAMES

    t = Table(title='Features')
    for col in ('Name', 'Inputs', 'Timeframes', 'What it is'):
        t.add_column(col)
    for d in list_features():
        t.add_row(f"[cyan]{d.name}[/cyan]", ', '.join(d.inputs),
                  'any' if d.timeframes == TIMEFRAMES else ', '.join(d.timeframes),
                  escape(d.summary))
    console.print(t)
    usable = [n for n in sorted(indicators._REGISTRY) if not indicators.indicator_info(n).lookahead]
    console.print(f"[dim]Also usable, as ind.<name>: {', '.join(usable)}[/dim]")
    t = Table(title='Sets')
    for col in ('Name', 'Features', 'Rows', 'Universe', 'Fingerprint'):
        t.add_column(col)
    for s in list_sets():
        t.add_row(f"[cyan]{s.name}[/cyan]", str(len(s)), s.rows, s.universe, s.fingerprint)
    console.print(t)


@features.command('show')
@click.argument('set_name')
def features_show(set_name):
    """The features in SET_NAME, by key (no database needed)."""
    from rich.markup import escape
    s = _feature_set(set_name)
    t = Table(title=f"{s.name}: {len(s)} features, {s.rows} rows over {s.universe}")
    t.add_column('Key', style='cyan', overflow='fold')
    t.add_column('Version', justify='right')
    t.add_column('What it is')
    for f in s:
        t.add_row(escape(f.key), f.version, escape(f.definition.summary))
    console.print(t)
    console.print(f"Fingerprint: [bold]{s.fingerprint}[/bold] "
                  "[dim](changes with the features or their versions)[/dim]")


@features.command('build')
@click.argument('set_name')
@_set_dates
@click.option('--min-coverage', type=click.FloatRange(0.0, 1.0), default=0.0, show_default=True,
              help='Drop rows with a smaller share of features present')
@click.option('--out', type=click.Path(dir_okay=False), default=None,
              help='Write the matrix to this .csv, .csv.gz or .parquet file')
@click.option('--force', is_flag=True, help='Overwrite --out if it exists')
def features_build(set_name, as_of, start, min_coverage, out, force):
    """Build SET_NAME's matrix: one row per date and stock.

    Without --out it only prints a summary. Missing values stay missing.

    \b
    Example: rosmerta features build v1
    Example: rosmerta features build v1 --start 2024-01-01 --out v1.csv
    """
    import importlib.util
    from pathlib import Path
    s = _feature_set(set_name)
    # Check the file before the build, not after
    if out:
        path = Path(out)
        if not path.name.endswith(('.csv', '.csv.gz', '.parquet')):
            raise click.BadParameter('use a .csv, .csv.gz or .parquet file', param_hint='--out')
        if path.suffix == '.parquet' and importlib.util.find_spec('pyarrow') is None:
            raise click.BadParameter('Parquet needs pyarrow, which is not installed; '
                                     'use .csv or .csv.gz', param_hint='--out')
        if not path.parent.is_dir():
            raise click.BadParameter(f'{path.parent} is not a directory', param_hint='--out')
        if path.exists() and not force:
            raise click.BadParameter(f'{path} exists; pass --force to overwrite it',
                                     param_hint='--out')
    matrix, _ = _build_features(s, as_of, start, min_coverage)
    _print_matrix_summary(s, matrix)
    if not out:
        console.print('[dim]Nothing written; pass --out FILE to save the matrix.[/dim]')
        return
    with console.status(f"Writing {path}…"):
        if path.suffix == '.parquet':
            matrix.to_parquet(path)
        else:
            matrix.to_csv(path)
    console.print(f"[green]✓[/green] Wrote {path} ({path.stat().st_size / 1e6:.1f} MB)",
                  soft_wrap=True)


@features.command('coverage')
@click.argument('set_name')
@_set_dates
@click.option('--by-stock', is_flag=True, help='One row per stock instead of per feature')
def features_coverage(set_name, as_of, start, by_stock):
    """How much of SET_NAME's matrix has values, thinnest first.

    Shows the share of all rows, and of the last day alone.
    """
    from rich.markup import escape
    s = _feature_set(set_name)
    matrix, coverage = _build_features(s, as_of, start)
    end = matrix.index.get_level_values('date').max()
    last = matrix.xs(end, level='date').notna()
    if by_stock:
        overall = coverage.drop(columns='all').mean()
        latest = last.mean(axis=1).reindex(overall.index)     # NaN: no bar that day
    else:
        overall, latest = coverage['all'], last.mean()
    t = Table(title=f"{s.name}: coverage by {'stock' if by_stock else 'feature'}")
    t.add_column('Stock' if by_stock else 'Feature', style='cyan', overflow='fold')
    t.add_column('All rows', justify='right')
    t.add_column(f'{end:%Y-%m-%d}', justify='right')
    for name in overall.sort_values(kind='stable').index:
        now = latest[name]
        t.add_row(escape(name), _share(overall[name]), '—' if now != now else _share(now))
    console.print(t)
    _print_matrix_summary(s, matrix)


# ─── Trained models (read-only) ─────────────────────────────
@cli.group('model')
def model_cmd():
    """Train and test models on stored data (read-only, exploratory)."""


@model_cmd.command('evaluate')
@click.option('--target', 'target_name', type=click.Choice(['return', 'drop']), default='return',
              show_default=True, help='Predict the return, or whether the price drops')
@click.option('--features', 'set_name', default=None,
              help='Feature set to train on (see `features list`)  '
                   '[default: v1-ranked for return, v1 for drop]')
@click.option('--bars', type=click.IntRange(min=1), default=21, show_default=True,
              help='How many trading days ahead to predict')
@click.option('--threshold', type=click.FloatRange(0.0, 1.0, min_open=True, max_open=True),
              default=None, help='With --target drop: how big a drop counts  [default: 0.08]')
@click.option('--first-test', type=click.DateTime(['%Y-%m-%d']), default='2022-01-01',
              show_default=True, help='Everything from here on is predicted, never trained on first')
@click.option('--top', type=click.IntRange(min=0), default=10, show_default=True,
              help='How many features to list by importance')
def model_evaluate(target_name, set_name, bars, threshold, first_test, top):
    """Does XGBoost predict better than simpler methods?

    It retrains every six months on earlier data only, then is judged each
    month-end beside the simpler methods on the same stocks. Nothing is saved.

    \b
    --target return: each stock's return over the next --bars trading days,
      less the average stock's, beside a linear model, the valuation score and
      its momentum pillar. IC is the rank correlation with what happened: 0 is
      no skill, 0.05 would be good.
    --target drop: the chance that the low touches --threshold below today's
      close within --bars trading days, beside a linear model and one that only
      knows each stock's volatility. AUC 0.5 is no skill, 1 is perfect.

    A t-statistic under about 2 could be luck.

    \b
    Example: rosmerta model evaluate
    Example: rosmerta model evaluate --target drop --threshold 0.10
    """
    import psycopg2
    from rich.markup import escape
    from db_config import get_db_config
    from features import Target, load_source
    from ml import ModelSpec, evaluate

    drop = target_name == 'drop'
    if threshold is not None and not drop:
        raise click.UsageError('--threshold only applies to --target drop')
    feature_set = _feature_set(set_name or ('v1' if drop else 'v1-ranked'))
    if drop:
        target = Target('drop_hit', 'daily', bars=bars,
                        threshold=0.08 if threshold is None else threshold)
        models = [('xgb', feature_set), ('logistic', feature_set),
                  ('logistic', _feature_set('vol-only'))]
    else:
        target = Target('fwd_excess_ret', 'daily', bars=bars)
        models = [('xgb', feature_set), ('ridge', feature_set)]
    spec, *rivals = (ModelSpec(f, target, model=m, first_test=f'{first_test:%Y-%m-%d}')
                     for m, f in models)
    conn = psycopg2.connect(**get_db_config())
    try:
        conn.set_session(readonly=True)
        with console.status('Loading stored data…'):
            source = load_source(conn, feature_set.universe)
            source.daily        # needs the connection, so load it now
        with console.status('Training and testing…'):
            result = evaluate(spec, source, rivals=rivals)
    except ValueError as e:
        raise click.ClickException(str(e))
    finally:
        conn.close()

    s = result.summary
    if not s['dates'].iloc[0]:
        raise click.ClickException('No month-end has enough stocks with every signal')
    if drop:
        shown = {'AUC': ('auc', '.3f'), 'Better than base rate': ('skill', '+.1%')}
    else:
        shown = {'IC': ('mean_ic', '+.3f'), 't': ('ic_t_stat', '+.1f'),
                 'Months > 0': ('ic_positive_share', '.0%'),
                 'Top − bottom fifth': ('mean_spread', '+.2%')}
    lead = {'XGBoost ahead by': ('ahead', '+.3f'), 't ': ('ahead_t', '+.1f')}
    t = Table(title=f"{escape(target.key)}: {s['dates'].iloc[0]} month-ends, "
                    f"{s['first_date'].iloc[0]:%Y-%m} to {s['last_date'].iloc[0]:%Y-%m}")
    t.add_column('Signal', style='cyan')
    for name in (*shown, *lead):
        t.add_column(name, justify='right')
    for name, r in s.iterrows():
        cells = [format(r[c], fmt) if r[c] == r[c] else '—' for c, fmt in shown.values()]
        cells += ['' if name == s.index[0] else format(r[c], fmt) if r[c] == r[c] else '—'
                  for c, fmt in lead.values()]
        t.add_row(escape(name), *cells)
    console.print(t)
    if drop:
        t = Table(title="XGBoost's forecasts against what happened, in five equal groups")
        for name in ('Forecasts', 'Average forecast', 'Dropped', 'Cases'):
            t.add_column(name, justify='right')
        for r in result.by_bucket.itertuples():
            t.add_row(f'{r.lowest:.0%}–{r.highest:.0%}', f'{r.forecast:.0%}', f'{r.happened:.0%}',
                      f'{r.n:,}')
        console.print(t)
    if top:
        t = Table(title='What XGBoost used most (share of its gain, average over retrains)')
        t.add_column('Feature', style='cyan', overflow='fold')
        t.add_column('Share', justify='right')
        for key, share in result.importance.head(top).items():
            t.add_row(escape(key), f'{share:.1%}')
        console.print(t)
    console.print(f"[dim]Model {spec.id}. {'' if drop else 'Returns are before costs. '}The stocks are "
                  "the ones watched today, so past results look better than they would have been.[/dim]")


@model_cmd.command('drops')
@click.option('--symbol', 'symbols', multiple=True,
              help='Show these stocks instead of your holdings (repeatable)')
@click.option('--threshold', type=click.FloatRange(0.0, 1.0, min_open=True, max_open=True),
              default=0.08, show_default=True, help='How big a drop counts')
@click.option('--bars', type=click.IntRange(min=1), default=21, show_default=True,
              help='Within how many trading days')
def model_drops(symbols, threshold, bars):
    """The chance that each stock you hold drops 8% in the next 21 trading days.

    A drop counts if the low touches it at any point, as a stop-loss order
    would. The estimate uses only each stock's volatility over the last 63
    trading days, which did as well as XGBoost (see `model evaluate --target
    drop`). In tests the riskiest stocks dropped a little more often than it said. It says nothing about direction, and it can't see earnings dates, news
    or a market-wide sell-off coming.

    Holdings come from your stored trades. A stock has to be in core or holdings.

    \b
    Example: rosmerta model drops
    Example: rosmerta model drops --threshold 0.12
    Example: rosmerta model drops --symbol NVDA --symbol KO
    """
    import psycopg2
    from rich.markup import escape
    from data_models.portfolio import Portfolio
    from db_config import get_db_config
    from features import Target, get_set, load_source
    from ml import ModelSpec, predict_latest

    vol_only = get_set('vol-only')
    spec = ModelSpec(vol_only, Target('drop_hit', 'daily', bars=bars, threshold=threshold),
                     model='logistic')
    conn = psycopg2.connect(**get_db_config())
    try:
        conn.set_session(readonly=True)
        wanted = list(dict.fromkeys(s.upper() for s in symbols))
        if not wanted:
            wanted = sorted(set(Portfolio(conn).get_holdings()['symbol']))
            if not wanted:
                raise click.ClickException('No open holdings in the stored trades; use --symbol')
        with console.status('Loading prices and working out the odds…'):
            source = load_source(conn, vol_only.universe)
            source.daily        # needs the connection, so load it now
            table = predict_latest(spec, source)
    except ValueError as e:
        raise click.ClickException(str(e))
    finally:
        conn.close()

    closes, newest = source.comparison.prices, table['date'].max()
    shown = table.reindex(wanted).sort_values('prediction', ascending=False, na_position='last')
    t = Table(title=f'Chance of a drop of {threshold * 100:.4g}% or more within {bars} trading days, '
                    f'from the close on {newest:%Y-%m-%d}')
    t.add_column('Symbol', style='cyan')
    for name in ('Close', 'Drop level', 'Chance', 'Riskier than', 'Its own history'):
        t.add_column(name, justify='right')
    notes = []
    for symbol, r in shown.iterrows():
        if r['prediction'] != r['prediction']:
            t.add_row(escape(symbol), *['—'] * 5)
            notes.append(f'{symbol}: ' + ('not in core or holdings' if symbol not in table.index
                                          else 'too little price history'))
            continue
        close = closes[symbol].dropna().iloc[-1]
        own = r['own_rate']
        t.add_row(escape(symbol), f'{close:,.2f}', f'{close * (1 - threshold):,.2f}',
                  f"{r['prediction']:.0%}", f"{r['percentile']:.0%} of stocks",
                  f'{own:.0%}' if own == own else '—')
        if r['date'] < newest:
            notes.append(f"{symbol}: last price is from {r['date']:%Y-%m-%d}")
    console.print(t)
    for note in notes:
        console.print(f'[yellow]{escape(note)}[/yellow]')
    console.print(f"[dim]The average stock is at {table['prediction'].mean():.0%}. \"Its own history\" is how "
                  "often the stock did this over all its stored prices. From volatility only: no "
                  "earnings dates, news or market view.[/dim]")


# ─── Clustering (read-only) ─────────────────────────────────
@cli.group('cluster')
def cluster_cmd():
    """Group similar stocks in core + holdings (read-only, exploratory)."""


def _cluster_source(as_of):
    """``UniverseSource`` for core + holdings, cut at ``as_of``."""
    import psycopg2
    from features import load_source
    from features.registry import DEFAULT_UNIVERSE
    with console.status('Loading prices…'):
        conn = psycopg2.connect(**get_db_config())
        try:
            conn.set_session(readonly=True)
            source = load_source(conn, DEFAULT_UNIVERSE)
            source.daily        # read now: the connection closes here
        finally:
            conn.close()
    if as_of is not None:
        source = source.cut(as_of)
        if source.comparison.closes.empty:
            raise click.ClickException(f'No stored prices on or before {as_of:%Y-%m-%d}')
    return source


def _cluster_report(as_of, mode, title, note_title, symbol, **options):
    """Run one clustering and print it. Returns the report."""
    from price_models import clustering as cl
    try:
        r = cl.report(_cluster_source(as_of), mode, **options)
    except ValueError as exc:
        raise click.ClickException(str(exc))
    rows = r['clusters']
    if symbol:
        symbol = symbol.upper()
        if symbol not in r['labels'].index:
            raise click.ClickException(f'{symbol} is not in any cluster (not in core or '
                                       'holdings, or too little history)')
        rows = rows[rows['cluster'] == r['labels'][symbol]]
    t = Table(title=title(r))
    t.add_column('#', justify='right')
    t.add_column('Stocks', justify='right')
    t.add_column(note_title)
    t.add_column('Move together', justify='right')
    t.add_column('Members')
    for c in rows.itertuples():
        names = ' '.join(f'[bold]{s}[/bold]' if s.endswith('●') else s
                         for s in c.members.split())
        t.add_row(str(c.cluster), str(c.stocks), c.note,
                  '—' if c.together != c.together else f'{c.together:+.2f}', names)
    console.print(t)
    if r['silhouette'] is not None:
        console.print(f"Silhouette {r['silhouette']:.2f} ({cl.strength(r['silhouette'])}); "
                      f"agreement between methods {r['agreement']:.2f} (1 = identical groups)")
    co = r['comovement']
    console.print(f"Average correlation of weekly returns beyond the market's: same cluster "
                  f"{co['same_cluster']:+.2f}, different clusters {co['different_cluster']:+.2f}, "
                  f"same sector {co['same_sector']:+.2f}")
    if r['dropped']:
        console.print(f"[dim]Left out (too little history): {', '.join(r['dropped'])}[/dim]")


@cluster_cmd.command('moves')
@click.option('--as-of', type=click.DateTime(['%Y-%m-%d']), default=None,
              help="Use only prices up to this day's close (default: all)")
@click.option('--k', type=click.IntRange(min=2), default=8, show_default=True,
              help='Number of clusters')
@click.option('--weeks', type=click.IntRange(min=52), default=104, show_default=True,
              help='Weeks of returns to use')
@click.option('--symbol', default=None, help="Show only this stock's cluster")
def cluster_moves_cmd(as_of, k, weeks, symbol):
    """Stocks that move together, from two years of weekly returns.

    The market's own move is taken out first. Use it to spot concentration:
    several holdings (●) in one cluster are partly the same bet.

    \b
    Example: rosmerta cluster moves
    Example: rosmerta cluster moves --symbol NVDA
    """
    _cluster_report(as_of, 'moves', lambda r: f"Stocks that move together — {r['weeks']} weeks to "
                                              f"{r['as_of']:%Y-%m-%d}",
                    'Main sectors', symbol, k=k, weeks=weeks)


@cluster_cmd.command('behaviour')
@click.option('--as-of', type=click.DateTime(['%Y-%m-%d']), default=None,
              help="Use only prices up to this day's close (default: all)")
@click.option('--k', type=click.IntRange(min=2), default=None,
              help='Number of clusters (default: best silhouette, 3 to 10)')
@click.option('--method', type=click.Choice(['kmeans', 'ward']), default='kmeans',
              show_default=True)
@click.option('--symbol', default=None, help="Show only this stock's cluster")
def cluster_behaviour_cmd(as_of, k, method, symbol):
    """Stocks in a similar state now: trend, volatility, stretch, momentum.

    A snapshot of the 23 price features, ranked across stocks. The groups change
    from week to week; for diversification use `cluster moves`.
    """
    _cluster_report(as_of, 'behaviour',
                    lambda r: f"Stocks behaving alike on {r['as_of']:%Y-%m-%d} "
                              f"({method}, k={r['k']})",
                    'Against the other stocks', symbol, k=k, method=method)


@cli.command('metrics')
@click.option('--lists', 'lists', default='core,holdings', show_default=True,
              help='Comma-separated watchlists')
@click.option('--symbol', 'symbols', multiple=True,
              help='Only these symbols (repeatable, case-insensitive)')
@click.option('--sort', 'sort_by', default='operating_margin', show_default=True,
              type=click.Choice(['symbol', 'gross_margin', 'operating_margin', 'net_margin',
                                 'fcf_margin', 'roe', 'roa', 'net_debt_to_op_income',
                                 'ocf_to_net_income', 'revenue_growth', 'op_income_growth']),
              help='Column to sort by (best first)')
@click.option('--as-of', default=None, help='As of YYYY-MM-DD (default: latest close)')
def metrics(lists, symbols, sort_by, as_of):
    """Derived fundamental metrics per stock, point in time (read-only).

    TTM margins (gross / operating / net / FCF), ROE and ROA on average
    balances, net debt and net debt / operating income (operating income stands
    in for EBITDA), OCF / net income, and YoY revenue and operating-income
    growth. Computed at read time from stored EDGAR rows; nothing is written.
    Design: project/design/financials-coverage.md (D8).

    \b
    Example: rosmerta metrics --sort roe
    Example: rosmerta metrics --symbol KO --symbol PEP
    """
    import math
    import psycopg2
    from price_models import fundamental_metrics as fm
    from price_models import valuation_score as vs

    names = [s.strip() for s in lists.split(',') if s.strip()]
    conn = psycopg2.connect(**get_db_config())
    try:
        conn.set_session(readonly=True)
        with console.status(f"Loading {', '.join(names)}…"):
            data = vs.load_universe(conn, names)
    finally:
        conn.close()
    if data.prices.empty:
        console.print(f"[yellow]No prices for {', '.join(names)}.[/yellow]")
        return
    snap = fm.metrics_snapshot(data, as_of=as_of)
    if symbols:
        wanted = {s.upper() for s in symbols}
        snap = snap[snap['symbol'].str.upper().isin(wanted)]
    if sort_by == 'symbol':
        snap = snap.sort_values('symbol')
    else:
        snap = snap.sort_values(sort_by, ascending=sort_by in fm.LOWER_IS_BETTER,
                                na_position='last')

    def pct(v):
        return "—" if v is None or (isinstance(v, float) and math.isnan(v)) else f"{v:.1%}"

    def num(v, fmt):
        return "—" if v is None or (isinstance(v, float) and math.isnan(v)) else format(v, fmt)

    t = Table(title=f"Fundamental metrics — {', '.join(names)} — as of "
                    f"{snap['as_of'].iat[0]:%Y-%m-%d}" if not snap.empty else "Fundamental metrics")
    for col, j in (("Symbol", "left"), ("Period", "left"), ("Gross", "right"), ("Op", "right"),
                   ("Net", "right"), ("FCF", "right"), ("ROE", "right"), ("ROA", "right"),
                   ("Net debt", "right"), ("ND/OpInc", "right"), ("OCF/NI", "right"),
                   ("Rev g", "right"), ("OpInc g", "right")):
        t.add_column(col, justify=j, style="cyan bold" if col == "Symbol" else None)
    for _, r in snap.iterrows():
        period = "—" if r['period_end'] is None or (isinstance(r['period_end'], float)) \
            or str(r['period_end']) == 'NaT' else f"{r['period_end']:%Y-%m-%d}"
        nd = r['net_debt']
        t.add_row(r['symbol'], period, pct(r['gross_margin']), pct(r['operating_margin']),
                  pct(r['net_margin']), pct(r['fcf_margin']), pct(r['roe']), pct(r['roa']),
                  num(nd / 1e9 if nd == nd else nd, ',.1f') + ("bn" if nd == nd else ""),
                  num(r['net_debt_to_op_income'], '.1f'), num(r['ocf_to_net_income'], '.2f'),
                  pct(r['revenue_growth']), pct(r['op_income_growth']))
    console.print(t)
    console.print("[dim]TTM figures from stored EDGAR rows, counted from their filing lag. "
                  "ND/OpInc uses operating income (no D&A stored), so it reads higher than "
                  "net debt / EBITDA. Banks and brokers have no gross or operating line, and "
                  "their OCF moves with client funds, so OCF/NI means little for them.[/dim]")


@cli.command('score')
@click.option('--lists', 'lists', default='core,holdings', show_default=True,
              help='Comma-separated watchlists ranked together')
@click.option('--top', default=25, show_default=True, help='Rows to show (0 = all)')
@click.option('--weights', default=None,
              help='Pillar weights, e.g. value=40,momentum=30,growth=30 (default: equal thirds)')
@click.option('--as-of', default=None, help='Score as of YYYY-MM-DD (default: latest close)')
@click.option('--backtest', is_flag=True,
              help='Also run the month-end rank backtest of the score and each pillar')
def score(lists, top, weights, as_of, backtest):
    """Rank the universe by the composite valuation score (value, momentum, growth).

    Each pillar is the mean of its factors' percentile ranks; points show what
    each pillar contributed. Stretch and band position are entry context only.
    Design: project/design/valuation-model.md.

    \b
    Example: rosmerta score --top 15
    Example: rosmerta score --weights value=2,momentum=1,growth=1 --backtest
    """
    import math
    import psycopg2
    from price_models import valuation_score as vs

    try:
        weights_dict = _parse_weights(weights)
        vs.normalise_weights(weights_dict)
    except ValueError as e:
        raise click.BadParameter(str(e), param_hint='--weights')
    names = [s.strip() for s in lists.split(',') if s.strip()]

    conn = psycopg2.connect(**get_db_config())
    try:
        conn.set_session(readonly=True)
        with console.status(f"Loading {', '.join(names)}…"):
            data = vs.load_universe(conn, names)
    finally:
        conn.close()
    if data.prices.empty:
        console.print(f"[yellow]No prices for {', '.join(names)}.[/yellow]")
        return
    with console.status("Scoring…"):
        table = vs.score_table(data, weights=weights_dict, as_of=as_of)

    def missing(v):
        return v is None or (isinstance(v, float) and math.isnan(v))

    def num(v, fmt):
        return "—" if missing(v) else format(v, fmt)

    def text(v):
        return "—" if missing(v) or v == "" else str(v)

    w = vs.normalise_weights(weights_dict)
    shown = table if top == 0 else table.head(top)
    t = Table(title=f"Valuation score — {', '.join(names)} — as of "
                    f"{table['as_of'].iat[0]:%Y-%m-%d}")
    t.add_column("#", justify="right", style="dim")
    t.add_column("Symbol", style="cyan bold")
    t.add_column("Score", justify="right", style="bold")
    for p in vs.PILLARS:
        t.add_column(f"{p.capitalize()} ({w[p]:.0%})", justify="right")
    t.add_column("Upside", justify="right")
    t.add_column("Excess 1y", justify="right")
    t.add_column("Rev growth", justify="right")
    t.add_column("Entry", style="dim")
    t.add_column("Coverage", style="dim")
    for _, r in shown.iterrows():
        held = " [magenta]●[/magenta]" if 'holdings' in str(r['lists']) else ""
        t.add_row(
            num(r['score_rank'], '.0f'), f"{r['symbol']}{held}", num(r['score'], '.1f'),
            *[num(r[f'{p}_points'], '.1f') for p in vs.PILLARS],
            num(r['upside'], '+.0%'), num(r['excess_1y'], '+.0%'),
            num(r['revenue_growth'], '+.0%'), text(r['entry']), text(r['coverage']),
        )
    console.print(t)
    n_scored = int(table['score'].notna().sum())
    console.print(f"[dim]{n_scored} of {len(table)} scored; pillar columns are points "
                  f"(they add up to the score). ● = in holdings. Entry = stretch from the "
                  f"200-day average vs its own 5 years; context only.[/dim]")

    if backtest:
        with console.status("Backtesting (month-ends, point-in-time)…"):
            res = vs.score_backtest(data, weights=weights_dict)
        bt_table = Table(title="Rank backtest: forward excess return vs the cross-section")
        for col, j in (("Signal", "left"), ("Horizon (bars)", "right"), ("Dates", "right"),
                       ("Mean IC", "right"), ("IC t-stat", "right"), ("IC > 0", "right"),
                       ("Top − bottom", "right")):
            bt_table.add_column(col, justify=j)
        for _, r in res.iterrows():
            bt_table.add_row(r['signal'].removesuffix('_score'), str(r['horizon_bars']), str(r.get('dates', 0)),
                             num(r.get('mean_ic'), '+.3f'), num(r.get('ic_t_stat'), '+.2f'),
                             num(r.get('ic_positive_share'), '.0%'),
                             num(r.get('mean_spread'), '+.1%'))
        console.print(bt_table)
        console.print("[dim]Reported, not used to tune the weights. Overlapping horizons "
                      "make the t-stat rough.[/dim]")


# ─── Check command group ────────────────────────────────────
@cli.group()
def check():
    """Data-quality checks on stored data."""
    pass


@check.command('gaps')
@click.option('--list', 'lists', default='core,holdings,benchmarks', show_default=True,
              help='Comma-separated watchlists to check')
@click.option('--bar-size', default='1 hour', show_default=True,
              type=click.Choice(INTRADAY_BAR_SIZES), help='Bar size to check')
@click.option('--detail/--summary', default=True, show_default=True,
              help='List every gap window, or one line per stock with gaps')
@click.option('--no-stale', is_flag=True,
              help='Leave out stocks whose bars stop before the latest session')
@click.option('--repair', is_flag=True,
              help='Plan a refetch of the missing/partial windows (a dry run unless --apply)')
@click.option('--apply', 'apply_', is_flag=True,
              help='With --repair: refetch the windows from IB (needs the Gateway) and recheck')
@click.option('--max-windows', default=20, show_default=True,
              help='With --repair: refetch at most this many windows, biggest first')
def check_gaps(lists, bar_size, detail, no_stale, repair, apply_, max_windows):
    """Find holes in stored price bars, and optionally refetch them.

    A session is a New York day on which most stored stocks have bars (so
    holidays and half-days need no calendar). Between a stock's first and last
    bar, a session with no bars is 'missing' and one with too few is 'partial';
    'stale' means its bars stop before the latest session.

    \b
    Example: rosmerta check gaps
    Example: rosmerta check gaps --list core --repair            # show the plan
    Example: rosmerta check gaps --list core --repair --apply    # refetch (Gateway)
    """
    import psycopg2
    from price_retrival import gaps as gp

    if apply_ and not repair:
        raise click.UsageError('--apply only makes sense with --repair')
    names = [s.strip() for s in lists.split(',') if s.strip()]

    def detect():
        conn = psycopg2.connect(**get_db_config())
        try:
            conn.set_session(readonly=True)
            ref = gp.load_reference_days(conn, bar_size)
            days = gp.load_stock_days(conn, names, bar_size)
        finally:
            conn.close()
        return days, gp.find_gaps(days, gp.sessions(ref), include_stale=not no_stale)

    with console.status("Checking stored bars…"):
        days, found = detect()
    if days.empty:
        console.print(f"[yellow]No {bar_size} bars for {', '.join(names)}.[/yellow]")
        return

    def d(ts):
        return f"{ts:%Y-%m-%d}"

    kind_style = {gp.MISSING: 'red', gp.PARTIAL: 'yellow', gp.STALE: 'magenta'}
    n_stocks = days['symbol'].nunique()
    title = f"Price gaps — {', '.join(names)} — {bar_size}"
    if found.empty:
        console.print(f"[green]✓ No gaps:[/green] {n_stocks} stocks, sessions to "
                      f"{d(days['day'].max())}.")
    elif detail:
        t = Table(title=title)
        for col, j in (("Symbol", "left"), ("Kind", "left"), ("From", "left"), ("To", "left"),
                       ("Sessions", "right"), ("Bars missing", "right")):
            t.add_column(col, justify=j)
        for r in found.itertuples():
            st = kind_style[r.kind]
            t.add_row(f"[cyan]{r.symbol}[/cyan]", f"[{st}]{r.kind}[/{st}]", d(r.start), d(r.end),
                      str(r.sessions), str(r.bars_missing))
        console.print(t)
    else:
        summ = gp.summarise(found, found['symbol'])
        t = Table(title=title)
        for col in ("Symbol", "Windows", "Missing", "Partial", "Stale", "Bars missing"):
            t.add_column(col, justify="left" if col == "Symbol" else "right")
        for r in summ.itertuples():
            t.add_row(f"[cyan]{r.symbol}[/cyan]", str(r.windows), str(r.missing_sessions),
                      str(r.partial_sessions), str(r.stale_sessions), str(r.bars_missing))
        console.print(t)
    if not found.empty:
        console.print(f"[dim]{found['symbol'].nunique()} of {n_stocks} stocks have gaps; "
                      f"{int(found['bars_missing'].sum())} bars missing in total. Stale means "
                      f"the refresh hasn't reached them (`refresh status`).[/dim]")

    if not repair:
        return
    plan = gp.plan_repairs(found, max_windows=max_windows)
    if plan.empty:
        console.print("[green]Nothing to repair[/green] (stale tails are left to the refresh).")
        return
    pt = Table(title=f"Repair plan ({len(plan)} window{'s' if len(plan) != 1 else ''}, "
                     f"biggest first)")
    for col, j in (("Symbol", "left"), ("Kind", "left"), ("Fetch from", "left"),
                   ("Fetch to", "left"), ("Bars missing", "right")):
        pt.add_column(col, justify=j)
    for r in plan.itertuples():
        pt.add_row(r.symbol, r.kind, r.fetch_start, r.fetch_end, str(r.bars_missing))
    console.print(pt)
    if not apply_:
        console.print("[dim]Dry run: nothing fetched. Add --apply to refetch these windows "
                      "from IB (upsert; needs the Gateway).[/dim]")
        return

    from price_retrival.bulk_fetch import _fetch_single_ticker
    from price_retrival.gateway import gateway_status, summary_line
    gw = gateway_status()
    if not gw['ok']:
        console.print(f"[red]✗ Gateway not ready:[/red] {summary_line(gw)}. Nothing fetched.")
        raise SystemExit(1)
    currency = {}
    conn = psycopg2.connect(**get_db_config())
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT symbol, currency FROM stocks WHERE symbol = ANY(%s)",
                        (list(plan['symbol'].unique()),))
            currency = dict(cur.fetchall())
    finally:
        conn.close()
    db_config = get_db_config()

    def fetch(symbol, start, end):
        return _fetch_single_ticker(symbol, currency.get(symbol) or 'USD', start, end,
                                    db_config, '127.0.0.1', 4001, 'SMART', bar_size)

    def on_window(i, r):
        mark = "[red]✗[/red]" if r.status == 'error' else "[green]↻[/green]"
        console.print(f"  {mark} {r.symbol} {d(r.start)} → {d(r.end)}: "
                      f"{r.bars_fetched} bars{(' — ' + r.note) if r.note else ''}")

    console.print(f"[cyan]Refetching {len(plan)} window(s) from IB…[/cyan]")
    results = gp.repair(plan, fetch, recheck=lambda: detect()[1], on_window=on_window)
    style = {'filled': 'green', 'partly filled': 'yellow', 'not filled': 'red', 'error': 'red'}
    rt = Table(title="Repair result")
    for col in ("Symbol", "Window", "Bars fetched", "Result"):
        rt.add_column(col)
    for r in results:
        st = style.get(r.status, 'white')
        rt.add_row(r.symbol, f"{d(r.start)} → {d(r.end)}", str(r.bars_fetched),
                   f"[{st}]{r.status}[/{st}]" + (f" ({r.note})" if r.status == 'error' else ''))
    console.print(rt)
    console.print("[dim]'not filled' usually means IB has no bars for those days (a trading "
                  "halt, or before the stock traded under this symbol).[/dim]")


@check.command('fundamentals')
@click.option('--list', 'lists', default='core,holdings', show_default=True,
              help='Comma-separated watchlists to check')
@click.option('--since', default=2021, show_default=True, type=int,
              help='Only report periods ending in or after this year (0 = all history)')
@click.option('--detail/--summary', default=False, show_default=True,
              help='List every finding, or one line per stock with counts per kind')
@click.option('--kind', 'kinds', multiple=True,
              type=click.Choice(['missing_quarter', 'missing_fields', 'label_clash', 'implausible',
                                 'stale', 'no_data', 'behind_filings']),
              help='With --detail: only these kinds (repeatable)')
@click.option('--symbol', 'symbols', multiple=True,
              help='Only these symbols (repeatable, case-insensitive)')
@click.option('--as-of', default=None, help='Date the stale check counts from (default today)')
@click.option('--filings', is_flag=True,
              help='Also compare with the newest 10-Q/10-K in SEC submissions (one request '
                   'per stock; needs the network and the `email` User-Agent)')
def check_fundamentals(lists, since, detail, kinds, symbols, as_of, filings):
    """Find holes in stored EDGAR fundamentals (read-only).

    Expected quarters come from each stock's own quarter ends, not from the
    Q1-Q4 labels (which are wrong for 52/53-week fiscal years). Kinds:
    missing_quarter, missing_fields (revenue / net_income / cash_flow / shares /
    eps empty in a quarter), label_clash (two period ends under one fiscal-year
    label), implausible (gross profit above revenue, or an impossible Q4), stale (latest period > 135 days old), no_data (no EDGAR rows) and,
    with --filings, behind_filings (a newer 10-Q/10-K is filed than stored).

    \b
    Example: rosmerta check fundamentals
    Example: rosmerta check fundamentals --detail --symbol JNJ
    Example: rosmerta check fundamentals --detail --kind label_clash --since 0
    """
    import pandas as pd
    import psycopg2
    from price_retrival import fundamentals_check as fc

    names = [s.strip() for s in lists.split(',') if s.strip()]
    since_ts = pd.Timestamp(year=since, month=1, day=1) if since else None
    with console.status("Checking stored fundamentals…"):
        conn = psycopg2.connect(**get_db_config())
        try:
            conn.set_session(readonly=True)
            members = fc.load_members(conn, names)
            rows = fc.load_rows(conn, names)
        finally:
            conn.close()
    if symbols:
        wanted = {s.upper() for s in symbols}
        members = [m for m in members if m.upper() in wanted]
        rows = rows[rows['symbol'].str.upper().isin(wanted)]
        missing = wanted - {m.upper() for m in members}
        if missing:
            console.print(f"[yellow]Not in {', '.join(names)}: {', '.join(sorted(missing))}[/yellow]")
    if not members:
        console.print(f"[yellow]No stocks in {', '.join(names)}.[/yellow]")
        return

    filed = None
    if filings:
        from price_retrival.edgar_api import EdgarFundamentalsFetcher
        fetcher = EdgarFundamentalsFetcher(db_config=None, user_agent=email)
        with_rows = sorted(set(rows['symbol'])) if not rows.empty else []
        with console.status(f"Checking SEC submissions for {len(with_rows)} stocks…"):
            filed = {s: fetcher.latest_periodic_filing(s) for s in with_rows}
    issues = fc.find_issues(rows, members, as_of=as_of, since=since_ts, filings=filed)
    scope = f"since {since}" if since else "all history"
    title = f"Fundamentals — {', '.join(names)} — {scope}"
    kind_style = {fc.MISSING_QUARTER: 'red', fc.MISSING_FIELDS: 'yellow',
                  fc.LABEL_CLASH: 'magenta', fc.STALE: 'blue', fc.NO_DATA: 'red',
                  fc.BEHIND_FILINGS: 'blue', fc.IMPLAUSIBLE: 'red'}

    def d(ts):
        return '' if pd.isna(ts) else f"{ts:%Y-%m-%d}"

    if issues.empty:
        console.print(f"[green]✓ No findings[/green] for {len(members)} stocks ({scope}).")
    elif detail:
        shown = issues[issues['kind'].isin(kinds)] if kinds else issues
        t = Table(title=title)
        for col in ("Symbol", "Kind", "Period end", "Detail"):
            t.add_column(col)
        for r in shown.itertuples():
            st = kind_style[r.kind]
            t.add_row(f"[cyan]{r.symbol}[/cyan]", f"[{st}]{r.kind}[/{st}]", d(r.period_end),
                      r.detail)
        console.print(t)
    else:
        summ = fc.summarise(issues, members)
        summ = summ[summ[fc.KINDS].sum(axis=1) > 0]
        t = Table(title=title)
        t.add_column("Symbol")
        for k in fc.KINDS:
            t.add_column(k.replace('_', ' ').capitalize(), justify="right")
        for r in summ.itertuples(index=False):
            cells = [str(getattr(r, k)) if getattr(r, k) else "[dim]·[/dim]" for k in fc.KINDS]
            t.add_row(f"[cyan]{r.symbol}[/cyan]", *cells)
        console.print(t)

    cov = fc.field_coverage(rows, since=since_ts)
    if cov['quarters'].iloc[0]:
        ct = Table(title=f"Stored quarters with each field group filled ({scope})")
        for col, j in (("Group", "left"), ("Filled", "right"), ("Quarters", "right"),
                       ("Share", "right")):
            ct.add_column(col, justify=j)
        for r in cov.itertuples(index=False):
            st = 'green' if r.share >= 0.95 else 'yellow' if r.share >= 0.5 else 'red'
            ct.add_row(r.group, str(r.filled), str(r.quarters), f"[{st}]{r.share:.0%}[/{st}]")
        console.print(ct)

    if not issues.empty:
        counts = issues['kind'].value_counts()
        parts = [f"{counts[k]} {k}" for k in fc.KINDS if k in counts]
        console.print(f"[dim]{issues['symbol'].nunique()} of {len(members)} stocks have findings: "
                      f"{', '.join(parts)}. --detail lists them; see "
                      f"project/design/fundamentals-quality.md.[/dim]")


@check.command('edgar-tags')
@click.argument('symbol')
@click.option('--column', default=None,
              help='Only this column (e.g. revenue, total_debt, interest_expense)')
@click.option('--all', 'show_all', is_flag=True,
              help='Also list mapped tags the company never used (0 facts)')
def check_edgar_tags(symbol, column, show_all):
    """Which XBRL concepts a company tags for each column (one EDGAR request).

    mapped = in XBRL_TAG_MAP (first match per period wins, in list order);
    component = an input to a derived column (total_liabilities, total_debt,
    gross_profit); candidate = present but not used, often why a column is
    empty. Design: project/design/financials-coverage.md (D7).

    \b
    Example: rosmerta check edgar-tags MS --column revenue
    """
    from price_retrival.edgar_api import EdgarFundamentalsFetcher, tag_coverage
    fetcher = EdgarFundamentalsFetcher(db_config=None, user_agent=email)
    info = fetcher.resolve_ticker(symbol)
    if not info:
        console.print(f"[red]{symbol.upper()} isn't in the SEC ticker list.[/red]")
        raise SystemExit(1)
    with console.status(f"Fetching companyfacts for {symbol.upper()}…"):
        facts = fetcher._fetch_company_facts(info['cik_padded'])
    if not facts:
        console.print(f"[red]No XBRL companyfacts for {symbol.upper()} (foreign filer?).[/red]")
        raise SystemExit(1)
    rows = [r for r in tag_coverage(facts, column) if show_all or r[3]]
    t = Table(title=f"{symbol.upper()} — {info['name']} — XBRL concepts (10-K/10-Q facts)")
    t.add_column("Column")
    t.add_column("Tag", overflow="fold")
    t.add_column("Role")
    t.add_column("Facts", justify="right")
    t.add_column("Range", no_wrap=True)
    role_style = {'mapped': 'green', 'component': 'cyan', 'candidate': 'yellow'}
    last_col = None
    for col, tag, role, n, first, last in rows:
        st = role_style[role] if n else 'dim'
        t.add_row(col if col != last_col else '', tag, f"[{st}]{role}[/{st}]", str(n),
                  f"{first[:7]}→{last[:7]}" if n else '—')
        last_col = col
    console.print(t)


# ─── Gateway command group ──────────────────────────────────
@cli.group()
def gateway():
    """IB Gateway checks (headless setup: see ops/ibc/README.md)."""
    pass


@gateway.command('status')
@click.option('--host', default='127.0.0.1', help='Gateway host (default: 127.0.0.1)')
@click.option('--port', default=4001, type=int, help='Gateway API port (default: 4001)')
@click.option('--quiet', '-q', is_flag=True,
              help='Print one line (for schedulers and logs)')
def gateway_status_cmd(host, port, quiet):
    """Is the Gateway running and logged in?

    Exit code 0 = up and logged in, 1 = nothing listening, 2 = listening but
    the API isn't ready (logged out, or waiting at a login / 2FA prompt).
    Account ids are never shown, only whether they are paper or live.
    """
    import sys
    from price_retrival.gateway import exit_code, gateway_status, summary_line

    status = gateway_status(host, port)
    if quiet:
        click.echo(summary_line(status))
        sys.exit(exit_code(status))

    table = Table(title=f"IB Gateway {host}:{port}", show_header=False)
    table.add_column("Check", style="bold")
    table.add_column("Result")
    ok, bad = "[green]✓[/green]", "[red]✗[/red]"
    table.add_row("Port open", ok if status['port_open'] else bad)
    table.add_row("API session", ok if status['api_ok'] else bad)
    if status['api_ok']:
        table.add_row("Login", f"{status['account_type']} "
                               f"({status['accounts']} account{'s' if status['accounts'] != 1 else ''})")
        table.add_row("Server version", str(status['server_version']))
        if status['server_time'] is not None:
            table.add_row("Server time (UTC)", f"{status['server_time']:%Y-%m-%d %H:%M:%S}")
            table.add_row("Clock skew", f"{status['clock_skew_s']} s")
        table.add_row("Connect time", f"{status['latency_ms']} ms")
    if status['error']:
        table.add_row("Problem", f"[yellow]{status['error']}[/yellow]")
    console.print(table)
    sys.exit(exit_code(status))


@gateway.command('stop')
@click.option('--port', default=4001, type=int, help='Gateway API port (default: 4001)')
def gateway_stop_cmd(port):
    """Stop the headless Gateway (to use IBKR Mobile or the website).

    IBKR allows one login at a time on a live account. Works whether the
    Gateway runs under the launch agent (unloaded until `gateway start` or the
    next login) or was started by hand. Scheduled refreshes skip prices while
    it's stopped.
    """
    import sys
    from price_retrival.gateway_control import stop

    with console.status("Stopping the IB Gateway..."):
        res = stop(port=port)
    colour = 'green' if res['ok'] else 'red'
    via = f" (via {res['method']})" if res['method'] else ''
    console.print(f"[{colour}]{res['message']}[/{colour}]{via}")
    sys.exit(0 if res['ok'] else 1)


@gateway.command('start')
@click.option('--port', default=4001, type=int, help='Gateway API port (default: 4001)')
@click.option('--wait/--no-wait', default=True,
              help='Wait for the login to finish (default: wait)')
@click.option('--timeout', default=180, type=int, help='Seconds to wait for the login')
def gateway_start_cmd(port, wait, timeout):
    """Start the headless Gateway (approve the 2FA prompt on your phone).

    Uses the launch agent when it's installed, else runs IBC's start script.
    With --wait (the default) it polls until logged in. Exit 0 = logged in,
    1 = failed to start, 2 = started but not logged in yet.
    """
    import sys
    from price_retrival.gateway import summary_line
    from price_retrival.gateway_control import start, wait_for_login

    res = start(port=port)
    via = f" (via {res['method']})" if res['method'] else ''
    console.print(f"[{'green' if res['ok'] else 'red'}]{res['message']}[/]{via}")
    if not res['ok']:
        sys.exit(1)
    if not wait:
        sys.exit(0)
    from price_retrival.gateway import gateway_status
    with console.status(f"Waiting up to {timeout}s for the login (approve 2FA on your phone)..."):
        status = wait_for_login(timeout=timeout,
                                check=lambda: gateway_status(port=port))
    console.print(summary_line(status))
    sys.exit(0 if status['ok'] else 2)


# ─── Refresh command group ──────────────────────────────────
@cli.group()
def refresh():
    """Scheduled data refresh (run by launchd; see ops/launchd/)."""
    pass


@refresh.command('run')
@click.option('--lists', default='core,benchmarks,holdings,fx',
              help='Comma-separated watchlists to refresh prices for (default: core,benchmarks,holdings,fx; fx also gets daily bars)')
@click.option('--no-prices', is_flag=True, help='Skip the Gateway check and price refresh')
@click.option('--no-trades', is_flag=True, help='Skip the single Flex trades attempt')
@click.option('--no-fundamentals', is_flag=True, help='Skip the weekly EDGAR fundamentals step')
def refresh_run(lists, no_prices, no_trades, no_fundamentals):
    """One refresh: one trades attempt → Gateway check → prices → weekly
    fundamentals → staleness.

    Appends a JSON line to ~/Library/Logs/rosmerta/refresh.jsonl and exits 0
    only if every step that ran succeeded and nothing is stale. The Flex
    trades step is attempted exactly once (no retry loop); if IB is too busy
    to answer, that's a warning, and the next run tries again. Fundamentals
    (core + holdings, from EDGAR) only run when the last successful fetch is
    a week old; other nights the step reports "not due".
    """
    import sys
    from workflows.refresh_data.scheduled import format_run, run

    names = tuple(x.strip() for x in lists.split(',') if x.strip())
    record = run(lists=names, prices=not no_prices, trades=not no_trades,
                 fundamentals=not no_fundamentals)
    click.echo(format_run(record))
    sys.exit(record['exit_code'])


@refresh.command('status')
@click.option('--lists', default='core,benchmarks,holdings,fx', help='Watchlists to check')
@click.option('--runs', default=5, type=int, help='How many recent runs to list')
def refresh_status(lists, runs):
    """Staleness now, and the most recent scheduled runs (read-only)."""
    import sys
    from datetime import date
    from workflows.refresh_data.scheduled import RUN_LOG, read_runs, step_staleness

    names = tuple(x.strip() for x in lists.split(',') if x.strip())
    res, report = step_staleness(names, date.today())
    table = Table(title="Data freshness")
    for col in ("Check", "Latest", "Age", "Limit", "", "Note"):
        table.add_column(col)
    for c in report['checks']:
        table.add_row(c['name'], c['value'] or '—', '—' if c['age'] is None else str(c['age']),
                      str(c['limit']), "[red]STALE[/red]" if c['stale'] else "[green]fresh[/green]",
                      c['note'])
    console.print(table)
    recent = read_runs(limit=runs)
    if not recent:
        console.print(f"[yellow]No runs logged yet[/yellow] ({RUN_LOG})")
    for r in reversed(recent):
        steps = ', '.join(f"{s['name']} {s['status']}" for s in r['steps'])
        style = 'green' if r.get('ok') else 'red'
        console.print(f"[{style}]{r['started'][:16]}Z[/{style}]  {steps}")
    sys.exit(1 if report['stale'] else 0)


# ─── Health / init ──────────────────────────────────────────
def _print_checks(title, checks):
    from workflows import health as hc
    style = {hc.OK: '[green]✓ ok[/green]', hc.WARN: '[yellow]! warn[/yellow]',
             hc.FAIL: '[red]✗ fail[/red]'}
    t = Table(title=title)
    t.add_column("Check")
    t.add_column("Status")
    t.add_column("ms", justify="right")
    t.add_column("Detail", overflow="fold")
    for c in checks:
        t.add_row(c.name, style[c.status], '' if c.latency_ms is None else str(c.latency_ms),
                  c.detail)
    console.print(t)


@cli.command('health')
@click.option('--lists', default='core,benchmarks,holdings,fx', show_default=True,
              help='Watchlists to judge freshness for')
@click.option('--detail', is_flag=True, help='List every stale ticker (default: the first 15)')
@click.option('--no-gateway', is_flag=True, help='Skip the IB Gateway check')
@click.option('--no-edgar', is_flag=True, help='Skip the SEC EDGAR request')
@click.option('-q', '--quiet', is_flag=True, help='One summary line (for schedulers)')
def health(lists, detail, no_gateway, no_edgar, quiet):
    """Is everything up, and how current is the data? (read-only)

    Services: PostgreSQL, the IB Gateway (as `gateway status`) and SEC EDGAR
    (one request). Freshness: the scheduled refresh's staleness checks per
    watchlist, plus the tickers whose last hourly bar is stale.
    Exit 0 = all ok and fresh, 1 = a service is down, 2 = services up but
    something is stale or only a warning.

    \b
    Example: rosmerta health
    Example: rosmerta health --no-gateway --lists fx
    """
    import sys
    from datetime import date
    from workflows import health as hc
    from workflows.refresh_data.scheduled import (
        PRICE_MAX_BUSINESS_DAYS, evaluate_staleness, load_staleness_facts)

    names = tuple(x.strip() for x in lists.split(',') if x.strip())
    services = []
    with console.status("Checking services…"):
        db_check, conn = hc.check_database(get_db_config())
        services.append(db_check)
        if not no_gateway:
            services.append(hc.check_gateway())
        if not no_edgar:
            services.append(hc.check_edgar(email))
    report, stale = None, []
    if conn is not None:
        try:
            report = evaluate_staleness(load_staleness_facts(conn, names), date.today())
            stale = hc.stale_tickers(conn, names, date.today())
        finally:
            conn.close()

    service_status = hc.overall(services)
    data_stale = bool(report and report['stale']) or bool(stale)
    code = 1 if service_status == hc.FAIL else 2 if (service_status == hc.WARN or data_stale) else 0
    if quiet:
        parts = [f"{c.name} {c.status}" for c in services]
        if report is not None:
            parts.append('data stale' if data_stale else 'data fresh')
        console.print(('OK ' if code == 0 else 'NOT OK ') + '; '.join(parts))
        sys.exit(code)

    _print_checks("Services", services)
    if report is not None:
        t = Table(title=f"Data freshness ({', '.join(names)})")
        for col in ("Check", "Latest", "Age", "Limit", "", "Note"):
            t.add_column(col)
        for c in report['checks']:
            t.add_row(c['name'], c['value'] or '—', '—' if c['age'] is None else str(c['age']),
                      str(c['limit']),
                      "[red]STALE[/red]" if c['stale'] else "[green]fresh[/green]", c['note'])
        console.print(t)
        if stale:
            shown = stale if detail else stale[:15]
            st = Table(title=f"Stale tickers: last hourly bar > {PRICE_MAX_BUSINESS_DAYS} "
                             f"weekdays old ({len(stale)})")
            for col in ("List", "Symbol", "Last bar", "Weekdays"):
                st.add_column(col)
            for r in shown:
                st.add_row(r['list'], r['symbol'],
                           '—' if r['last_bar'] is None else f"{r['last_bar']:%Y-%m-%d}",
                           '—' if r['age'] is None else str(r['age']))
            console.print(st)
            if len(stale) > len(shown):
                console.print(f"[dim]… {len(stale) - len(shown)} more (--detail).[/dim]")
        else:
            console.print("[green]✓ Every ticker's hourly bars are current.[/green]")
    else:
        console.print("[yellow]Freshness skipped: no database connection.[/yellow]")
    verdict = {0: "[green]All good.[/green]",
               1: "[red]A service is down (see above).[/red]",
               2: "[yellow]Services up, but something needs attention (see above).[/yellow]"}
    console.print(verdict[code])
    sys.exit(code)


@cli.command('init')
@click.option('--no-gateway', is_flag=True, help='Skip the Gateway port check')
def init(no_gateway):
    """Setup checklist for a new machine or database (read-only).

    Checks the .env variables, the database connection, the schema against the
    fresh-create bundle (db/init.sql + db/create/*.sql), the watchlists the
    refresh relies on, the log directory and the Gateway port, then prints the
    commands for anything missing. It never creates, seeds or changes anything.

    \b
    Example: rosmerta init
    """
    import sys
    from pathlib import Path
    from workflows import health as hc

    checks = []
    env_file = Path(__file__).resolve().parent / '.env'
    checks.append(hc.Check('.env file', hc.OK if env_file.exists() else hc.WARN,
                           str(env_file) if env_file.exists()
                           else 'not found (cp .env.example .env); using the environment'))
    checks += hc.env_checks()
    db_check, conn = hc.check_database(get_db_config())
    checks.append(db_check)
    if conn is not None:
        try:
            schema = hc.check_schema(conn)
            checks.append(schema)
            if schema.status == hc.OK:
                checks += hc.check_watchlists(conn)
        finally:
            conn.close()
    checks.append(hc.check_log_dir())
    if not no_gateway:
        from price_retrival.gateway import port_open
        up = port_open()
        checks.append(hc.Check('IB Gateway port', hc.OK if up else hc.WARN,
                               '127.0.0.1:4001 listening' if up else
                               'nothing on 127.0.0.1:4001; start it with `rosmerta gateway '
                               'start` (needed for prices, not for setup)'))
    _print_checks("Setup", checks)

    steps = []
    by = {c.name: c for c in checks}
    if by.get('env: required') and by['env: required'].status == hc.FAIL:
        steps.append("cp .env.example .env  # then fill in DB_* and email")
    if db_check.status == hc.FAIL:
        steps.append("Check DB_* in .env and that PostgreSQL is running "
                     "(brew services list | grep postgresql)")
    sc = by.get('schema')
    if sc and sc.status == hc.FAIL:
        steps.append("./db/rebuild.sh  # empty database only" if 'empty database' in sc.detail
                     else "Apply the missing migrations from db/db_scripts/migrations/")
    for name, seed in hc.EXPECTED_WATCHLISTS.items():
        c = by.get(f'watchlist: {name}')
        if c and c.status == hc.FAIL:
            steps.append(f"psql … -f {seed.split(' ')[0]}  # seed '{name}'")
    if steps:
        console.print("[bold]Next steps[/bold]")
        for s_ in steps:
            console.print(f"  {s_}")
    else:
        console.print("[green]Setup looks complete.[/green] Next: `rosmerta health`, then "
                      "`rosmerta refresh run` (or the backfills in README.md).")
    sys.exit(1 if hc.overall(checks) == hc.FAIL else 0)


# ─── Bulk command group ─────────────────────────────────────
@cli.group()
def bulk():
    """Bulk operations across watchlists."""
    pass


@bulk.command('price')
@click.option('--list', '-l', 'list_name', required=True,
              help='Watchlist name to fetch (e.g. core, pharma_top20)')
@click.option('--start', '-s', default=None,
              help='Start date (YYYY-MM-DD) for every ticker. Omit to continue each '
                   'ticker from its last stored bar.')
@click.option('--end', '-e', default=None, help='End date (YYYY-MM-DD). Omit for up to today.')
@click.option('--exchange', default='SMART', help='IB exchange routing (default: SMART)')
@click.option('--delay', default=2, type=int,
              help='Seconds between tickers to avoid IB rate limits (default: 2)')
@click.option('--bar-size', default='1 hour', type=click.Choice(BAR_SIZES),
              help='Bar size / timeframe (default: 1 hour). Sub-hourly over long '
                   'ranges issues many IB requests — keep the window tight.')
@click.option('--dry-run', is_flag=True, default=False,
              help='Show what would be fetched without fetching')
def bulk_price(list_name, start, end, exchange, delay, bar_size, dry_run):
    """Fetch price bars for all stocks in a watchlist at the given bar size.

    Without --start each ticker continues from its last stored bar at that
    bar size; give --start to backfill or repair a range for the whole list.

    Example: rosmerta bulk price --list core
    Example: rosmerta bulk price --list core --start 2025-01-01 --end 2025-02-01
    Example: rosmerta bulk price -l core -s 2026-10-20 -e 2026-10-24 --bar-size '1 min'
    """
    _run_bulk_fetch(list_name, start, end, dry_run, 'price',
                    exchange=exchange, delay=delay, bar_size=bar_size)


@bulk.command('fundamentals')
@click.option('--list', '-l', 'list_name', required=True,
              help='Watchlist name to fetch (e.g. core, pharma_top20)')
@click.option('--start', '-s', default=None, help='Start date (YYYY-MM-DD). Omit for all available.')
@click.option('--end', '-e', default=None, help='End date (YYYY-MM-DD). Omit for up to present.')
@click.option('--dry-run', is_flag=True, default=False,
              help='Show what would be fetched without fetching')
@click.option('--force', is_flag=True, default=False,
              help='Force re-fetch all tickers, ignoring freshness check')
@click.option('--max-age', default=30, type=int,
              help='Skip tickers fetched within this many days (default: 30)')
@click.option('--replace', is_flag=True, default=False,
              help="Delete each stock's stored EDGAR rows before saving the re-fetch "
                   "(one transaction per stock; full history only; implies --force). "
                   "Backs up the fundamentals table to CSV first.")
@click.option('--backup-dir', default=None, type=click.Path(file_okay=False),
              help='With --replace: where the CSV backup goes (default: db_exports/)')
def bulk_fundamentals(list_name, start, end, dry_run, force, max_age, replace, backup_dir):
    """Fetch fundamental data from SEC EDGAR for all stocks in a watchlist.

    Tickers with a successful fetch within --max-age days are skipped
    unless --force is used. --replace is for reloading after a fetcher fix
    that changes labels (an upsert would keep the old rows beside the new).

    Example: rosmerta bulk fundamentals --list core
    Example: rosmerta bulk fundamentals --list core --start 2020-01-01 --end 2024-12-31
    Example: rosmerta bulk fundamentals --list core --force
    Example: rosmerta bulk fundamentals --list core --replace
    """
    if replace:
        if start or end:
            raise click.UsageError('--replace needs the full history: drop --start/--end')
        force = True
        if not dry_run:
            path = _backup_fundamentals(backup_dir)
            console.print(f"[green]✓ Backed up fundamentals[/green] → {path}")
    _run_bulk_fetch(list_name, start, end, dry_run, 'fundamentals',
                    force=force, max_age_days=max_age, replace=replace)


def _backup_fundamentals(backup_dir=None):
    """COPY the whole fundamentals table to a timestamped CSV (with header);
    returns the path. Restore with COPY fundamentals FROM ... CSV HEADER."""
    import psycopg2
    from datetime import datetime as _dt
    from pathlib import Path
    out_dir = Path(backup_dir) if backup_dir else Path(__file__).resolve().parent / 'db_exports'
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"fundamentals-backup-{_dt.now():%Y%m%d-%H%M%S}.csv"
    conn = psycopg2.connect(**get_db_config())
    try:
        with conn.cursor() as cur, open(path, 'w', newline='') as fh:
            cur.copy_expert("COPY (SELECT * FROM fundamentals ORDER BY fundamental_id) "
                            "TO STDOUT WITH CSV HEADER", fh)
    finally:
        conn.close()
    return path

@bulk.command('dividends')
@click.option('--list', '-l', 'list_name', required=True,
              help='Watchlist name to fetch (e.g. core, pharma_top20)')
@click.option('--start', '-s', default=None,
              help='Start date (YYYY-MM-DD). Omit for all available.')
@click.option('--end', '-e', default=None,
              help='End date (YYYY-MM-DD). Omit for up to present.')
@click.option('--exchange', default='SMART', help='IB exchange routing (default: SMART)')
@click.option('--delay', default=1, type=int,
              help='Seconds between tickers (default: 1)')
@click.option('--dry-run', is_flag=True, default=False,
              help='Show what would be fetched without fetching')
def bulk_dividends(list_name, start, end, exchange, delay, dry_run):
    """Fetch dividend history from IB for all stocks in a watchlist.
 
    Each ticker is derived from IB's adjusted prices. Tickers that return
    any dividend records are added to the 'dividends' watchlist
    automatically (duplicates are ignored).
 
    Example: rosmerta bulk dividends --list core
    Example: rosmerta bulk dividends --list core --start 2018-01-01
    """
    _run_bulk_fetch(list_name, start, end, dry_run, 'dividends',
                    exchange=exchange, delay=delay)
 


# ─── Futures command group ──────────────────────────────────
@cli.group()
def futures():
    """Futures contracts: register term structures and fetch OHLCV.

    Contracts-as-stocks model: a root (ES) and each contract (ESZ26) are rows
    in `stocks`; a contract's candles are ordinary price_hourly rows. Register
    a root's live chain once, then fetch bars per contract (front-month by
    default). Roll / continuous-series are not wired yet (see the board).
    """
    pass


def _render_futures_contracts(root, title=None):
    """Print a root's registered contracts, marking the nearest expiry and the
    contract the continuous series follows. DB-only."""
    import psycopg2
    from data_models.futures import active_contract
    from price_retrival import futures as fut

    conn = psycopg2.connect(**get_db_config())
    try:
        rows = fut.get_child_contracts(conn, root)
        front = fut.get_front_contract(conn, root)
        active = active_contract(conn, root) if rows else None
    finally:
        conn.close()

    if not rows:
        console.print(f"[yellow]No registered contracts for {root}.[/yellow]")
        return

    front_sid = front[0] if front else None
    table = Table(title=title or f"{root} — Contracts ({len(rows)})")
    table.add_column("Symbol", style="cyan")
    table.add_column("Expiry", style="dim")
    table.add_column("Mult", justify="right", style="dim")
    table.add_column("conId", justify="right", style="dim")
    table.add_column("", style="green bold")
    for sid, sym, expiry, mult, conid in rows:
        table.add_row(
            sym,
            str(expiry) if expiry else "—",
            f"{float(mult):g}" if mult is not None else "—",
            str(conid) if conid else "—",
            ", ".join((["◄ front"] if sid == front_sid else [])
                      + ([f"◄ active ({root}.c1)"] if sym == active else [])),
        )
    console.print(table)


def _futures_venue(root, exchange, currency):
    """A root's exchange and currency: the options given, else the known market's."""
    from price_retrival.futures import market_for
    try:
        market = market_for(root, exchange, currency)
    except ValueError as e:
        raise click.UsageError(str(e))
    return market.exchange, market.currency


@futures.command('register')
@click.argument('root')
@click.option('--exchange', default=None,
              help='Real futures exchange (default: the known market\'s, else CME)')
@click.option('--currency', default=None,
              help='Contract currency (default: the known market\'s, else USD)')
@click.option('--include-expired', is_flag=True,
              help='Also enumerate expired contracts (default: live only)')
def futures_register(root, exchange, currency, include_expired):
    """Enumerate and register a futures root's live term structure from IB.

    Pulls the contract chain via reqContractDetails and registers the root plus
    every contract (idempotent). No price bars are fetched — use `futures fetch`.

    Example: rosmerta futures register ES --exchange CME
    """
    from price_retrival.ib_api import IBStockDataFetcher

    root = root.upper()
    exchange, currency = _futures_venue(root, exchange, currency)
    console.print(f"[cyan]Registering {root} term structure[/cyan] on {exchange}…")

    with IBStockDataFetcher(host='127.0.0.1', port=4001,
                            db_config=get_db_config()) as fetcher:
        results = fetcher.register_futures_term_structure(
            root, exchange, currency=currency, include_expired=include_expired
        )

    if results is None:
        console.print(f"[red]Could not register {root} (IB/DB error).[/red]")
        return
    if not results:
        console.print(f"[yellow]No contracts found for {root} on {exchange}.[/yellow]")
        return

    _render_futures_contracts(root, title=f"{root} — Registered ({len(results)} contracts)")
    console.print("[green]✓ Term structure registered[/green]")


@futures.command('list')
@click.argument('root')
def futures_list(root):
    """List a root's registered contracts. No IB call.

    "front" is the nearest expiry; "active" is the one the continuous series
    follows, where most of the trading is. They differ in the days before an expiry.

    Example: rosmerta futures list ES
    """
    _render_futures_contracts(root.upper())


@futures.command('fetch')
@click.argument('root')
@click.option('--expiry', default=None,
              help='Contract expiry YYYYMMDD. Omit to fetch the front month.')
@click.option('--exchange', default=None,
              help='Real futures exchange (default: the known market\'s, else CME)')
@click.option('--currency', default=None,
              help='Contract currency (default: the known market\'s, else USD)')
@click.option('--start', '-s', default=None,
              help='Start date (YYYY-MM-DD, UTC). Default: ~30 days back.')
@click.option('--end', '-e', default=None,
              help='End date (YYYY-MM-DD, UTC). Default: now.')
@click.option('--bar-size', default='1 hour', type=click.Choice(BAR_SIZES),
              help='Bar size / timeframe (default: 1 hour). Sub-hourly over long '
                   'ranges issues many IB requests — keep the window tight.')
@click.option('--include-expired', is_flag=True,
              help='Allow --expiry to name an already-expired contract '
                   '(for backfilling history; requires --expiry)')
@click.option('--no-db', is_flag=True, help='Skip database storage')
def futures_fetch(root, expiry, exchange, currency, start, end, bar_size,
                  include_expired, no_db):
    """Fetch bars for a futures contract (front-month by default) at a bar size.

    With no --expiry, registers the term structure and fetches the active
    (front-month) contract. Front-month selection needs the DB, so --no-db
    requires an explicit --expiry. IB only qualifies live contracts by default;
    pass --include-expired (with --expiry) to backfill one that has expired.

    Example: rosmerta futures fetch ES                   # front month
    Example: rosmerta futures fetch ES --expiry 20261218
    Example: rosmerta futures fetch ES --expiry 20261218 --bar-size '1 min'
    Example: rosmerta futures fetch ES --expiry 20260320 --include-expired -s 2026-01-01 -e 2026-03-21
    """
    from price_retrival.ib_api import IBStockDataFetcher

    root = root.upper()
    exchange, currency = _futures_venue(root, exchange, currency)
    if no_db and not expiry:
        console.print("[red]--no-db requires --expiry (front-month selection needs the DB).[/red]")
        return
    if include_expired and not expiry:
        console.print("[red]--include-expired requires --expiry (the front month is never expired).[/red]")
        return

    db_config = get_db_config(no_db)
    with IBStockDataFetcher(host='127.0.0.1', port=4001, db_config=db_config) as fetcher:
        if expiry:
            label = f"{root} {expiry}"
            console.print(f"[cyan]Fetching {label} {bar_size} bars[/cyan] on {exchange} ({start or '~30d'} → {end or 'now'})")
            df = fetcher.get_futures_hourly_bars(
                root, expiry, exchange, currency=currency,
                start_date=start, end_date=end, save_to_db=not no_db,
                include_expired=include_expired, bar_size=bar_size,
            )
        else:
            console.print(f"[cyan]Fetching {root} front-month {bar_size} bars[/cyan] on {exchange} ({start or '~30d'} → {end or 'now'})")
            out = fetcher.get_front_month_hourly_bars(
                root, exchange, currency=currency,
                start_date=start, end_date=end, save_to_db=not no_db,
                bar_size=bar_size,
            )
            if out is None:
                console.print(f"[red]No active {root} contract found (register the chain first?).[/red]")
                return
            label, df = out

    if df is None or df.empty:
        console.print(f"[red]No data retrieved for {label}[/red]")
        return

    table = Table(title=f"{label} — {bar_size} Bars")
    table.add_column("Metric", style="cyan")
    table.add_column("Value", style="green")
    table.add_row("Bars fetched", str(len(df)))
    table.add_row("Date range (UTC)", f"{df['date'].min()} → {df['date'].max()}")
    table.add_row("Open (first)", f"{df.iloc[0]['open']:.2f}")
    table.add_row("Close (last)", f"{df.iloc[-1]['close']:.2f}")
    table.add_row("High (max)", f"{df['high'].max():.2f}")
    table.add_row("Low (min)", f"{df['low'].min():.2f}")
    table.add_row("Total volume", f"{df['volume'].sum():,.0f}")
    console.print(table)

    if not no_db:
        console.print("[green]✓ Saved to database[/green]")
    else:
        console.print("[yellow]Database storage skipped (--no-db)[/yellow]")


@futures.command('continuous')
@click.argument('root')
@click.option('--symbol', default=None,
              help='Continuous series symbol (default: <ROOT>.c<DEPTH>)')
@click.option('--bar-size', default='1 hour', type=click.Choice(INTRADAY_BAR_SIZES),
              help='Bar size / timeframe to splice (default: 1 hour). Must match '
                   'the size the contracts were fetched at.')
@click.option('--depth', default=1, type=click.IntRange(1, 3), show_default=True,
              help='1 = front month (.c1); 2 = second month (.c2), rolling on .c1\'s dates')
@click.option('--recompute-rolls', is_flag=True,
              help='Rebuild every roll from the bars instead of reusing the stored schedule')
@click.option('--min-coverage', default=0.8, type=click.FloatRange(0.0, 1.0), show_default=True,
              help='With --depth 2+: store only if the deeper contract has bars for at least '
                   'this share of every window (thinly traded deferred months leave gaps)')
@click.option('--no-hourly', is_flag=True,
              help='With a finer --bar-size: skip storing hourly bars rolled up from it')
def futures_continuous(root, symbol, bar_size, depth, recompute_rolls, min_coverage, no_hourly):
    """Build + store a root's continuous series from its registered contracts.

    Splices the root's contracts (already fetched into the DB) into one gap-free
    series using a volume roll + ratio back-adjustment, stored as a CONTFUT child
    (e.g. ES.c1). The series is built at --bar-size, reading and writing the
    bar-size-aware price_bars table, so a root can carry an hourly and a 1-min
    continuous side by side. Fetch the contracts first with `futures fetch`
    (at the matching --bar-size). No IB call.

    The roll schedule is stored in futures_roll and reused on the next build, so
    past rolls stay put as old contracts gain bars; --recompute-rolls rebuilds
    them. `futures rolls ROOT` shows the stored schedule.

    With a finer --bar-size, the last step stores hourly bars rolled up from the
    series and its contracts, replacing hourly bars already stored for those
    hours. Hourly to monthly analysis reads them. --no-hourly skips it.

    Example: rosmerta futures continuous ES
    Example: rosmerta futures continuous ES --bar-size '1 min'
    Example: rosmerta futures continuous ES --bar-size '1 min' --depth 2
    """
    import psycopg2
    from price_retrival.continuous import build_and_store_continuous

    root = root.upper()
    console.print(f"[cyan]Building {bar_size} .c{depth} continuous series for {root}[/cyan] "
                  "(volume roll + ratio adjust)…")

    conn = psycopg2.connect(**get_db_config())
    try:
        result = build_and_store_continuous(conn, root, series_symbol=symbol, bar_size=bar_size,
                                            depth=depth, recompute_rolls=recompute_rolls,
                                            min_coverage=min_coverage)
        hours = None
        if result and result.get('stored', True) and bar_size != '1 hour' and not no_hourly:
            from price_retrival.rollup import roll_up_root
            try:
                hours = roll_up_root(conn, root, result['symbol'], source=bar_size)
            except ValueError as e:
                raise click.ClickException(
                    f"{result['symbol']} was stored at {bar_size}, but not hourly: {e}")
    finally:
        conn.close()

    if result is None:
        console.print(f"[yellow]Nothing to build for {root} — no contracts with candles. "
                      f"Fetch some first (e.g. `futures fetch {root}`).[/yellow]")
        return
    if result.get('coverage'):
        ct = Table(title=f"{result['symbol']} — coverage per window")
        for col in ("Front", "Series contract", "From (UTC)", "To (UTC)", "Coverage"):
            ct.add_column(col, justify="right" if col == "Coverage" else "left")
        for w in result['coverage']:
            st = 'green' if w['coverage'] >= 0.8 else 'yellow' if w['coverage'] >= 0.5 else 'red'
            ct.add_row(w['front'], w['symbol'], str(w['lo'] or 'start')[:16],
                       str(w['hi'] or 'now')[:16], f"[{st}]{w['coverage']:.0%}[/{st}]")
        console.print(ct)
    if not result.get('stored', True):
        console.print(f"[red]✗ {result['symbol']} not stored:[/red] {result['reason']}.")
        return

    console.print(
        f"[green]✓ {result['symbol']}[/green] — {result['bars']:,} bars from "
        f"{len(result['contracts'])} contract(s): {', '.join(result['contracts'])}"
    )
    if result['rolls']:
        _print_rolls(f"{result['symbol']} — Roll schedule ({result['reused']} front roll(s) "
                     "reused from storage)", result['rolls'])
    else:
        console.print("[dim]Single active contract — no rolls (series = front month).[/dim]")
    if hours:
        console.print(f"[green]✓ Hourly bars[/green] rolled up from {bar_size}: "
                      f"{hours.get(result['symbol'], 0):,} for {result['symbol']}, "
                      f"{sum(n for s, n in hours.items() if s != result['symbol']):,} for "
                      f"{sum(s != result['symbol'] for s in hours)} contract(s)")


def _print_rolls(title, rolls):
    import pandas as pd
    table = Table(title=title)
    table.add_column("From", style="cyan")
    table.add_column("To", style="cyan")
    table.add_column("Roll (UTC)", style="dim")
    table.add_column("Ratio", justify="right", style="yellow")
    table.add_column("Method", style="dim")
    for r in rolls:
        ts = pd.Timestamp(r['roll_ts']).tz_convert('UTC')
        table.add_row(r['from'], r['to'], f"{ts:%Y-%m-%d %H:%M}", f"{r['ratio']:.5f}",
                      r.get('method', ''))
    console.print(table)


@futures.command('rolls')
@click.argument('root')
@click.option('--depth', default=1, type=click.IntRange(1, 3), show_default=True,
              help='Which series: 1 = .c1, 2 = .c2')
@click.option('--bar-size', default='1 hour', type=click.Choice(INTRADAY_BAR_SIZES),
              help='Bar size of the series (default: 1 hour)')
def futures_rolls(root, depth, bar_size):
    """Show the stored roll schedule of a continuous series (read-only).

    Example: rosmerta futures rolls ES --bar-size '1 min'
    """
    import psycopg2
    from price_retrival.continuous import load_rolls

    symbol = f"{root.upper()}.c{depth}"
    conn = psycopg2.connect(**get_db_config())
    try:
        conn.set_session(readonly=True)
        rolls = load_rolls(conn, symbol, bar_size)
    finally:
        conn.close()
    if not rolls:
        console.print(f"[yellow]No stored rolls for {symbol} at {bar_size}. Build it with "
                      f"`futures continuous {root.upper()} --depth {depth} --bar-size "
                      f"'{bar_size}'`.[/yellow]")
        return
    _print_rolls(f"{symbol} ({bar_size}) — stored roll schedule",
                 [{'from': f, 'to': t, **v} for (f, t), v in rolls.items()])


# ─── Shared bulk fetch logic ───────────────────────────────
def _resolve_watchlist(list_name):
    """Resolve a watchlist name to its tickers. Returns tickers or None."""
    from price_retrival.bulk_fetch import get_watchlist_tickers, get_available_lists
    import psycopg2

    db_config = get_db_config()
    conn = psycopg2.connect(**db_config)
    try:
        tickers = get_watchlist_tickers(conn, list_name)

        if tickers is None:
            console.print(f"[red]Watchlist '{list_name}' not found.[/red]")
            available = get_available_lists(conn)
            if available:
                console.print("\n[dim]Available watchlists:[/dim]")
                for name, count in available:
                    console.print(f"  [cyan]{name}[/cyan] ({count} stocks)")
            else:
                console.print("[dim]No watchlists found. Create one first.[/dim]")
            return None

        if not tickers:
            console.print(
                f"[yellow]Watchlist '{list_name}' exists but has no active stocks.[/yellow]"
            )
            return None

        return tickers
    finally:
        conn.close()


def _show_dry_run(list_name, tickers, starts=None):
    """Display a dry-run preview table (with each ticker's start when incremental)."""
    table = Table(title=f"Dry run — {list_name}")
    table.add_column("Symbol", style="cyan")
    table.add_column("Exchange", style="dim")
    table.add_column("Currency", style="dim")
    if starts:
        table.add_column("From")
    for t in tickers:
        row = [t['symbol'], t['exchange'], t['currency']]
        if starts:
            row.append(starts.get(t['symbol'], ''))
        table.add_row(*row)
    console.print(table)
    console.print(f"\n[dim]Dry run complete. Remove --dry-run to fetch.[/dim]")


def _show_results(results, list_name, record_label='Records'):
    """Display the summary table and totals after a bulk fetch."""
    console.print()

    succeeded = [r for r in results if r.status == 'success']
    failed = [r for r in results if r.status == 'error']
    empty = [r for r in results if r.status == 'empty']
    skipped = [r for r in results if r.status == 'skipped']

    summary = Table(title=f"Bulk fetch complete — {list_name}")
    summary.add_column("Symbol", style="cyan")
    summary.add_column("Status")
    summary.add_column(record_label, justify="right")
    summary.add_column("Notes", style="dim")

    for r in results:
        if r.status == 'success':
            status_str = "[green]✓[/green]"
            count_str = f"{r.records:,}"
        elif r.status == 'skipped':
            status_str = "[blue]⊘[/blue]"
            count_str = "—"
        elif r.status == 'empty':
            status_str = "[yellow]—[/yellow]"
            count_str = "0"
        else:
            status_str = "[red]✗[/red]"
            count_str = "0"

        summary.add_row(r.symbol, status_str, count_str, r.note)

    console.print(summary)

    total = sum(r.records for r in results)
    console.print(
        f"\n[bold]Summary:[/bold] "
        f"[green]{len(succeeded)} succeeded[/green], "
        f"[blue]{len(skipped)} skipped[/blue], "
        f"[yellow]{len(empty)} empty[/yellow], "
        f"[red]{len(failed)} failed[/red] — "
        f"{total:,} total {record_label.lower()} fetched"
    )

def _run_bulk_fetch(list_name, start, end, dry_run, fetch_type,
                    exchange='SMART', delay=2, force=False, max_age_days=30,
                    bar_size='1 hour', replace=False):
    """Shared implementation for bulk price, fundamentals, and dividends."""
    from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, MofNCompleteColumn
    from price_retrival.bulk_fetch import (
        bulk_fetch_prices, bulk_fetch_fundamentals, bulk_fetch_dividends,
        incremental_starts, tomorrow,
    )
 
    tickers = _resolve_watchlist(list_name)
    if tickers is None:
        return
 
    # ── Incremental price windows ───────────────────────────
    # Without --start, each ticker continues from its last stored bar.
    starts = None
    if fetch_type == 'price':
        end = end or tomorrow()
        if start is None:
            import psycopg2
            conn = psycopg2.connect(**get_db_config())
            try:
                starts = incremental_starts(
                    conn, [t['symbol'] for t in tickers], bar_size)
            finally:
                conn.close()

    # ── Preview ─────────────────────────────────────────────
    date_range = ""
    if starts is not None:
        date_range = f"  each from its last stored bar → {end}"
    elif start and end:
        date_range = f"  {start} → {end}"
    elif start:
        date_range = f"  from {start}"
    elif end:
        date_range = f"  up to {end}"
 
    console.print(
        f"\n[bold]Bulk {fetch_type} fetch:[/bold] [cyan]{list_name}[/cyan] "
        f"({len(tickers)} stocks){date_range}"
    )
 
    if dry_run:
        _show_dry_run(list_name, tickers, starts)
        return
 
    # ── Fetch with progress ─────────────────────────────────
    db_config = get_db_config()
 
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        console=console,
    ) as progress:
        task = progress.add_task(f"Fetching {list_name}...", total=len(tickers))
 
        def on_start(i, symbol):
            progress.update(task, description=f"Fetching {symbol}...")
 
        def on_complete(i, result):
            if result.status == 'error':
                console.print(f"  [red]✗ {result.symbol}: {result.error}[/red]")
            progress.update(task, advance=1)
 
        if fetch_type == 'price':
            results = bulk_fetch_prices(
                tickers=tickers,
                start=start,
                end=end,
                db_config=db_config,
                exchange=exchange,
                delay=delay,
                bar_size=bar_size,
                on_ticker_start=on_start,
                on_ticker_complete=on_complete,
                starts=starts,
            )
            record_label = 'Bars'
 
        elif fetch_type == 'fundamentals':
            if replace:
                console.print("[yellow]--replace: each stock's EDGAR rows are deleted and "
                              "re-saved in one transaction[/yellow]")
            elif force:
                console.print("[yellow]--force: re-fetching all tickers[/yellow]")
            else:
                console.print(
                    f"[dim]Skipping tickers fetched within the last "
                    f"{max_age_days} days (use --force to override)[/dim]"
                )
 
            results = bulk_fetch_fundamentals(
                tickers=tickers,
                db_config=db_config,
                user_agent=email,
                start=start,
                end=end,
                max_age_days=max_age_days,
                force=force,
                on_ticker_start=on_start,
                on_ticker_complete=on_complete,
                replace=replace,
            )
            record_label = 'Periods'
 
        elif fetch_type == 'dividends':
            results = bulk_fetch_dividends(
                tickers=tickers,
                db_config=db_config,
                start=start,
                end=end,
                exchange=exchange,
                delay=delay,
                on_ticker_start=on_start,
                on_ticker_complete=on_complete,
            )
            record_label = 'Dividends'
 
        else:
            raise ValueError(f"Unknown fetch_type: {fetch_type}")
 
    _show_results(results, list_name, record_label)


if __name__ == '__main__':
    cli()
