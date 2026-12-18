"""Portfolio analytics: positions and performance derived from executed trades.

Read-only, like the rest of ``data_models``: ``trade`` rows (ingested by
``fetch trades`` from IB Flex) are the source of truth, and positions are
derived on every run. Design: ``project/design/portfolio-analytics.md``.

Decisions applied (the design's recommended defaults, 2026-12-14):

- **D1 FIFO** cost basis: each sell closes the oldest open shares first, so
  every closed slice has an exact entry, exit and holding period.
- **D2 derive in memory**: nothing is written to ``position``.
- **D3 opening positions**: shares with no buy in the history (transfers in
  from another broker) come from the ``opening_lot`` table as synthetic BUYs at
  their ``as_of`` (or ``opening_lots`` passed in). Any sell still unmatched is
  reported in ``unmatched``, never invented.
- **D4 fees** (phase 3, 2026-12-18): ``trade.commission`` (a positive cost)
  is spread per share, so each closed slice carries its share of the buy and
  sell commissions (``fees``) and ``realized_net = realized - fees``. Price
  P&L columns (``realized``, ``unrealized``) stay gross; a trade with no
  stored commission gives NaN fees, never 0.
- **D5 prices**: unrealized P&L uses the latest ``1 hour`` close at or before
  ``as_of`` from ``price_bars``; a held symbol with no bars gets NaN and a
  ``price_missing`` flag, never 0.
- **D6 dividends**: *entitled* income from the IB-derived per-share history
  (``dividends``, ``source='ib_adjusted'``): shares held at the close before
  each ex-date × the amount, gross of withholding; attributed to lots. Since
  phase 3 the cash actually *received* (and the withholding tax) comes from
  ``cash_transaction`` (IB Flex Cash Transactions), per symbol, and is
  reported next to the entitled figure (``dividends_received``).

The trader is long-only (buy then sell, never short), so a sell that can't be
matched is a data gap, not a short.
"""
from __future__ import annotations

from collections import deque
from typing import Optional

import numpy as np
import pandas as pd

TRADE_COLUMNS = ['trade_id', 'symbol', 'side', 'qty', 'price', 'dt']   # + optional 'commission'
OPEN_LOT_COLUMNS = ['symbol', 'qty', 'price', 'open_dt', 'open_trade_id', 'synthetic', 'fees']
CLOSED_COLUMNS = ['symbol', 'qty', 'open_price', 'close_price', 'open_dt', 'close_dt',
                  'open_trade_id', 'close_trade_id', 'synthetic_open', 'realized',
                  'return_pct', 'hold_days', 'fees', 'realized_net']
UNMATCHED_COLUMNS = ['trade_id', 'symbol', 'qty', 'price', 'dt']


# ============================================================
# FIFO matching (pure)
# ============================================================
def _utc(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True)


def fifo_match(trades: pd.DataFrame, opening_lots: Optional[pd.DataFrame] = None):
    """Match sells to the oldest open buys, per symbol.

    ``trades``: ``TRADE_COLUMNS`` (``side`` is ``BUY``/``SELL``, ``qty`` positive;
    ``commission`` optional: the trade's fee as a positive cost, NaN = unknown).
    ``opening_lots``: optional ``symbol, qty, price, dt`` rows treated as BUYs
    flagged ``synthetic`` (for positions bought before the trade history).

    Returns ``(open_lots, closed, unmatched)`` DataFrames. Trades are processed
    in ``(dt, trade_id)`` order, with opening lots first at the same instant,
    so same-second split fills match deterministically.
    """
    rows = []
    if opening_lots is not None and not opening_lots.empty:
        for r in opening_lots.itertuples(index=False):
            rows.append((pd.Timestamp(r.dt, tz='UTC') if pd.Timestamp(r.dt).tzinfo is None
                         else pd.Timestamp(r.dt).tz_convert('UTC'),
                         0, -1, None, r.symbol, 'BUY', float(r.qty), float(r.price), True,
                         float(getattr(r, 'commission', np.nan))))
    has_fees = 'commission' in trades.columns
    for r in trades.itertuples(index=False):
        dt = pd.Timestamp(r.dt)
        dt = dt.tz_localize('UTC') if dt.tzinfo is None else dt.tz_convert('UTC')
        fee = float(r.commission) if has_fees and r.commission is not None else np.nan
        rows.append((dt, 1, r.trade_id, r.trade_id, r.symbol, str(r.side).upper(),
                     float(r.qty), float(r.price), False, fee))
    rows.sort(key=lambda x: (x[0], x[1], x[2]))

    lots: dict[str, deque] = {}
    closed, unmatched = [], []
    for dt, _, _, trade_id, symbol, side, qty, price, synthetic, fee in rows:
        if qty <= 0:
            continue
        fee_ps = fee / qty   # NaN stays NaN: unknown, never 0
        book = lots.setdefault(symbol, deque())
        if side == 'BUY':
            book.append({'qty': qty, 'price': price, 'dt': dt, 'trade_id': trade_id,
                         'synthetic': synthetic, 'fee_ps': fee_ps})
            continue
        remaining = qty
        while remaining > 1e-9 and book:
            lot = book[0]
            m = min(remaining, lot['qty'])
            fees = m * (lot['fee_ps'] + fee_ps)
            realized = m * (price - lot['price'])
            closed.append({
                'symbol': symbol, 'qty': m, 'open_price': lot['price'], 'close_price': price,
                'open_dt': lot['dt'], 'close_dt': dt, 'open_trade_id': lot['trade_id'],
                'close_trade_id': trade_id, 'synthetic_open': lot['synthetic'],
                'realized': realized,
                'return_pct': price / lot['price'] - 1.0,
                'hold_days': (dt - lot['dt']).total_seconds() / 86400.0,
                'fees': fees, 'realized_net': realized - fees,
            })
            lot['qty'] -= m
            remaining -= m
            if lot['qty'] <= 1e-9:
                book.popleft()
        if remaining > 1e-9:
            unmatched.append({'trade_id': trade_id, 'symbol': symbol, 'qty': remaining,
                              'price': price, 'dt': dt})

    open_rows = [{'symbol': s, 'qty': l['qty'], 'price': l['price'], 'open_dt': l['dt'],
                  'open_trade_id': l['trade_id'], 'synthetic': l['synthetic'],
                  'fees': l['qty'] * l['fee_ps']}
                 for s, book in lots.items() for l in book]
    return (pd.DataFrame(open_rows, columns=OPEN_LOT_COLUMNS),
            pd.DataFrame(closed, columns=CLOSED_COLUMNS),
            pd.DataFrame(unmatched, columns=UNMATCHED_COLUMNS))


# ============================================================
# Dividends (entitled, D6)
# ============================================================
def _ex_dates_held(open_dt, close_dt, divs: pd.DataFrame, as_of) -> pd.DataFrame:
    """Dividend rows a share held from ``open_dt`` to ``close_dt`` (None =
    still held) is entitled to: bought before the ex-date, not sold before it."""
    ex = divs['ex_date']
    keep = (ex > open_dt.date()) & (ex <= as_of.date())
    if close_dt is not None:
        keep &= ex <= close_dt.date()
    return divs[keep]


def attach_dividends(open_lots: pd.DataFrame, closed: pd.DataFrame, dividends: pd.DataFrame,
                     as_of) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Add ``dividends`` (cash income, gross) to each open lot and closed slice.

    ``dividends``: ``symbol, ex_date (date), amount`` per share. Every share is
    in exactly one open lot or closed slice, so summing both gives the book's
    entitled income without double counting. Also returns one row per
    (holding, ex-date) payment: ``symbol, ex_date, shares, amount, income, closed``.
    """
    as_of = pd.Timestamp(as_of)
    as_of = as_of.tz_localize('UTC') if as_of.tzinfo is None else as_of
    divs = dividends.copy()
    if not divs.empty:
        divs['ex_date'] = pd.to_datetime(divs['ex_date']).dt.date
    by_sym = {s: g for s, g in divs.groupby('symbol')} if not divs.empty else {}
    events = []

    def income(row, close_dt, is_closed):
        g = by_sym.get(row.symbol)
        if g is None:
            return 0.0
        hit = _ex_dates_held(row.open_dt, close_dt, g, as_of)
        for e in hit.itertuples(index=False):
            events.append({'symbol': row.symbol, 'ex_date': e.ex_date, 'shares': row.qty,
                           'amount': float(e.amount), 'income': row.qty * float(e.amount),
                           'closed': is_closed})
        return float(row.qty * hit['amount'].astype(float).sum())

    ol = open_lots.copy()
    ol['dividends'] = [income(r, None, False) for r in ol.itertuples(index=False)]
    cl = closed.copy()
    cl['dividends'] = [income(r, r.close_dt, True) for r in cl.itertuples(index=False)]
    cl['total_return_pct'] = ((cl['close_price'] - cl['open_price']) * cl['qty']
                              + cl['dividends']) / (cl['open_price'] * cl['qty'])
    ev = pd.DataFrame(events, columns=['symbol', 'ex_date', 'shares', 'amount', 'income', 'closed'])
    return ol, cl, ev


# ============================================================
# Holdings, P&L and stats (pure)
# ============================================================
HOLDING_COLUMNS = ['symbol', 'qty', 'avg_cost', 'cost_basis', 'last_close', 'last_bar_ts',
                   'market_value', 'unrealized', 'unrealized_pct', 'dividends', 'lots',
                   'synthetic_lots', 'first_open', 'price_missing', 'fees']


def holdings(open_lots: pd.DataFrame, last_closes: pd.DataFrame) -> pd.DataFrame:
    """One row per held symbol. ``last_closes``: ``symbol, close, ts``.

    ``unrealized`` is NaN (and ``price_missing`` True) when there is no price,
    never 0.
    """
    if open_lots.empty:
        return pd.DataFrame(columns=HOLDING_COLUMNS)
    ol = open_lots.copy()
    if 'dividends' not in ol:
        ol['dividends'] = 0.0
    if 'fees' not in ol:
        ol['fees'] = np.nan
    ol['cost'] = ol['qty'] * ol['price']
    g = ol.groupby('symbol').agg(qty=('qty', 'sum'), cost_basis=('cost', 'sum'),
                                 dividends=('dividends', 'sum'), lots=('qty', 'size'),
                                 fees=('fees', lambda s: s.sum(min_count=len(s))),
                                 synthetic_lots=('synthetic', 'sum'),
                                 first_open=('open_dt', 'min')).reset_index()
    g['avg_cost'] = g['cost_basis'] / g['qty']
    px = last_closes.rename(columns={'close': 'last_close', 'ts': 'last_bar_ts'})
    g = g.merge(px[['symbol', 'last_close', 'last_bar_ts']], on='symbol', how='left')
    g['price_missing'] = g['last_close'].isna()
    g['market_value'] = g['qty'] * g['last_close']
    g['unrealized'] = g['market_value'] - g['cost_basis']
    g['unrealized_pct'] = g['unrealized'] / g['cost_basis']
    g['synthetic_lots'] = g['synthetic_lots'].astype(int)
    return g[HOLDING_COLUMNS].sort_values('symbol', ignore_index=True)


def realized_summary(closed: pd.DataFrame, by: str = 'symbol') -> pd.DataFrame:
    """Realized P&L (gross, fees, net; dividends when attached) by ``symbol``,
    ``month`` or ``total``. ``fees`` is NaN for a group with any unknown fee."""
    if by not in ('symbol', 'month', 'total'):
        raise ValueError("by must be 'symbol', 'month' or 'total'")
    if closed.empty:   # e.g. an as_of before the first sell
        return pd.DataFrame(columns=[by, 'slices', 'shares', 'cost', 'realized', 'fees',
                                     'realized_net', 'dividends', 'return_pct',
                                     'net_return_pct', 'total_return_pct'])
    c = closed.copy()
    if 'dividends' not in c:
        c['dividends'] = 0.0
    if 'fees' not in c:
        c['fees'] = np.nan
    c['cost'] = c['qty'] * c['open_price']
    if by == 'total':
        c['key'] = 'total'
    elif by == 'month':
        c['key'] = pd.to_datetime(c['close_dt'], utc=True).dt.strftime('%Y-%m')
    else:
        c['key'] = c['symbol']
    out = c.groupby('key').agg(slices=('qty', 'size'), shares=('qty', 'sum'),
                               cost=('cost', 'sum'), realized=('realized', 'sum'),
                               fees=('fees', lambda s: s.sum(min_count=len(s))),
                               dividends=('dividends', 'sum')).reset_index()
    out = out.rename(columns={'key': by})
    out['realized_net'] = out['realized'] - out['fees']
    out['return_pct'] = out['realized'] / out['cost']
    out['net_return_pct'] = out['realized_net'] / out['cost']
    out['total_return_pct'] = (out['realized'] + out['dividends']) / out['cost']
    return out[[by, 'slices', 'shares', 'cost', 'realized', 'fees', 'realized_net', 'dividends',
                'return_pct', 'net_return_pct', 'total_return_pct']]


def performance_stats(closed: pd.DataFrame) -> dict:
    """Outcome stats over closed slices (gross). Empty book → ``{'slices': 0}``."""
    if closed.empty:
        return {'slices': 0}
    c = closed
    wins, losses = c[c['realized'] > 0], c[c['realized'] < 0]
    avg_win = float(wins['realized'].mean()) if len(wins) else np.nan
    avg_loss = float(losses['realized'].mean()) if len(losses) else np.nan
    cost = float((c['qty'] * c['open_price']).sum())
    divs = float(c['dividends'].sum()) if 'dividends' in c else 0.0
    best = c.loc[c['return_pct'].idxmax()]
    worst = c.loc[c['return_pct'].idxmin()]
    return {
        'slices': int(len(c)), 'symbols': int(c['symbol'].nunique()),
        'wins': int(len(wins)), 'losses': int(len(losses)),
        'win_rate': float(len(wins) / len(c)),
        'avg_win': avg_win, 'avg_loss': avg_loss,
        'median_return_pct': float(c['return_pct'].median()),
        'payoff_ratio': (avg_win / abs(avg_loss)) if len(wins) and len(losses) else np.nan,
        'avg_hold_days': float(c['hold_days'].mean()),
        'median_hold_days': float(c['hold_days'].median()),
        'realized': float(c['realized'].sum()), 'dividends': divs,
        'fees': float(c['fees'].sum(min_count=len(c))) if 'fees' in c else np.nan,
        'fees_missing': int(c['fees'].isna().sum()) if 'fees' in c else int(len(c)),
        'cost': cost, 'return_pct': float(c['realized'].sum()) / cost if cost else np.nan,
        'total_return_pct': (float(c['realized'].sum()) + divs) / cost if cost else np.nan,
        'best': f"{best['symbol']} {best['return_pct'] * 100:+.1f}%",
        'worst': f"{worst['symbol']} {worst['return_pct'] * 100:+.1f}%",
    }


RECONCILE_COLUMNS = ['symbol', 'derived_qty', 'ib_qty', 'difference', 'status']


def reconcile(holdings_df: pd.DataFrame, ib_positions: pd.DataFrame) -> pd.DataFrame:
    """Compare derived open holdings with live IB positions (``symbol, qty``).

    ``status``: ``match``; ``more in IB`` (shares the trade history doesn't
    explain, typically bought before it starts); ``fewer in IB`` (the trades
    say they're held, IB says not: a missing sell or a transfer);
    ``not in trades`` / ``not in IB``. Only quantities are compared.
    """
    d = holdings_df[['symbol', 'qty']].rename(columns={'qty': 'derived_qty'})
    i = ib_positions.groupby('symbol', as_index=False)['qty'].sum().rename(columns={'qty': 'ib_qty'})
    m = d.merge(i, on='symbol', how='outer')
    m[['derived_qty', 'ib_qty']] = m[['derived_qty', 'ib_qty']].fillna(0.0)
    m['difference'] = m['ib_qty'] - m['derived_qty']

    def status(r):
        if abs(r.difference) < 1e-9:
            return 'match'
        if r.derived_qty == 0:
            return 'not in trades'
        if r.ib_qty == 0:
            return 'not in IB'
        return 'more in IB' if r.difference > 0 else 'fewer in IB'
    m['status'] = [status(r) for r in m.itertuples(index=False)]
    m = m[m['ib_qty'].ne(0) | m['derived_qty'].ne(0)]
    return m[RECONCILE_COLUMNS].sort_values(['status', 'symbol'], ignore_index=True)


DIVIDEND_RECEIVED_COLUMNS = ['symbol', 'payments', 'received', 'withholding', 'net',
                             'entitled', 'difference', 'first_pay', 'last_pay']


def dividends_received(cash: pd.DataFrame, events: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """Cash dividends actually received per symbol, next to the entitled figure.

    ``cash``: ``symbol, txn_type, amount, pay_date`` (from ``cash_transaction``).
    ``received`` = dividends + payments in lieu (gross), ``withholding`` = tax
    withheld (negative), ``net`` = their sum. ``entitled`` comes from
    ``attach_dividends``' events; ``difference`` = received - entitled, so a
    gap shows ex-dates paid after ``as_of``, or holdings the trades don't
    explain (Decision 3). Other cash types are ignored.
    """
    cols = DIVIDEND_RECEIVED_COLUMNS
    c = cash[cash['txn_type'].isin(['dividend', 'payment_in_lieu', 'withholding_tax'])].copy() \
        if not cash.empty else cash
    if c.empty:
        out = pd.DataFrame(columns=cols)
    else:
        c['amount'] = c['amount'].astype(float)
        c['is_div'] = c['txn_type'].isin(['dividend', 'payment_in_lieu'])
        c['div_amt'] = c['amount'].where(c['is_div'], 0.0)
        c['tax_amt'] = c['amount'].where(~c['is_div'], 0.0)
        out = c.groupby('symbol').agg(
            payments=('is_div', 'sum'), received=('div_amt', 'sum'),
            withholding=('tax_amt', 'sum'), first_pay=('pay_date', 'min'),
            last_pay=('pay_date', 'max')).reset_index()
        out['payments'] = out['payments'].astype(int)
        out['net'] = out['received'] + out['withholding']
    ent = (events.groupby('symbol')['income'].sum().rename('entitled').reset_index()
           if events is not None and not events.empty
           else pd.DataFrame(columns=['symbol', 'entitled']))
    out = out.merge(ent, on='symbol', how='outer') if not out.empty else \
        ent.assign(payments=0, received=0.0, withholding=0.0, net=0.0,
                   first_pay=None, last_pay=None)
    for col in ('received', 'withholding', 'net', 'entitled'):
        out[col] = out[col].astype(float).fillna(0.0)
    out['payments'] = out['payments'].fillna(0).astype(int)
    out['difference'] = out['received'] - out['entitled']
    return out[cols].sort_values('symbol', ignore_index=True)


# ============================================================
# Loaders + the Portfolio class
# ============================================================
_TRADES_SQL = """
SELECT t.trade_id, s.symbol, t.trade_type, t.stock_quantity, t.stock_price, t.trade_datetime,
       t.commission
FROM trade t
JOIN stocks s ON s.stock_id = t.stock_id
WHERE t.trade_datetime <= %s
ORDER BY t.trade_datetime, t.trade_id
"""

_LAST_CLOSE_SQL = """
SELECT DISTINCT ON (s.symbol) s.symbol, pb.close, pb.timestamp
FROM price_bars pb
JOIN stocks s ON s.stock_id = pb.stock_id
WHERE s.symbol = ANY(%s) AND pb.bar_size = %s AND pb.timestamp <= %s
ORDER BY s.symbol, pb.timestamp DESC
"""

_DIVIDENDS_SQL = """
SELECT s.symbol, d.ex_date, d.amount
FROM dividends d
JOIN stocks s ON s.stock_id = d.stock_id
WHERE s.symbol = ANY(%s) AND d.source = 'ib_adjusted' AND d.ex_date <= %s
ORDER BY s.symbol, d.ex_date
"""


_CASH_SQL = """
SELECT s.symbol, c.txn_type, c.amount, c.pay_date
FROM cash_transaction c
JOIN stocks s ON s.stock_id = c.stock_id
WHERE c.pay_date <= %s
ORDER BY s.symbol, c.pay_date
"""


_OPENING_SQL = """
SELECT s.symbol, o.quantity, o.cost_price, o.as_of, o.commission, o.source
FROM opening_lot o
JOIN stocks s ON s.stock_id = o.stock_id
WHERE o.as_of <= %s
ORDER BY o.as_of, o.opening_lot_id
"""


def _rows(conn, sql, params, columns):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=columns)


def _num(s):
    return pd.to_numeric(s.astype(object), errors='coerce').astype(float)


class Portfolio:
    """Read-only view of the traded book, derived from ``trade``.

    Lazy-cached like ``Asset``/``Market``: each ``get_*`` computes on first
    call. ``as_of`` replays trades, prices and dividends up to that instant
    (default: now). Price P&L is gross; commissions are reported as ``fees``
    with ``realized_net`` beside it (D4). Entitled dividends are gross of
    withholding; ``get_dividends_received`` has the cash actually paid (D6).
    """

    def __init__(self, conn, as_of=None, bar_size: str = '1 hour',
                 opening_lots: Optional[pd.DataFrame] = None):
        self.as_of = (pd.Timestamp.now(tz='UTC') if as_of is None
                      else pd.Timestamp(as_of).tz_localize('UTC') if pd.Timestamp(as_of).tzinfo is None
                      else pd.Timestamp(as_of).tz_convert('UTC'))
        self.bar_size = bar_size
        self.opening_lots = opening_lots
        self._trades = None
        self._lots = None
        self._holdings = None
        self._dividend_events = None
        self._cash = None
        self.conn = conn

    # -- loading -------------------------------------------------------
    def get_trades(self, conn=None) -> pd.DataFrame:
        if self._trades is None:
            df = _rows(conn or self.conn, _TRADES_SQL, (self.as_of.to_pydatetime(),),
                       TRADE_COLUMNS + ['commission'])
            df['qty'], df['price'] = _num(df['qty']), _num(df['price'])
            df['commission'] = _num(df['commission'])
            df['dt'] = _utc(df['dt'])
            self._trades = df
        return self._trades

    def get_opening_lots(self, conn=None) -> pd.DataFrame:
        """Opening lots (D3B): those passed in, else ``opening_lot`` rows up to ``as_of``."""
        if self.opening_lots is None:
            df = _rows(conn or self.conn, _OPENING_SQL, (self.as_of.to_pydatetime(),),
                       ['symbol', 'qty', 'price', 'dt', 'commission', 'source'])
            for c in ('qty', 'price', 'commission'):
                df[c] = _num(df[c])
            df['dt'] = _utc(df['dt'])
            self.opening_lots = df
        return self.opening_lots

    def get_lots(self, conn=None):
        """``(open_lots, closed, unmatched)`` with entitled dividends attached."""
        if self._lots is None:
            conn = conn or self.conn
            open_lots, closed, unmatched = fifo_match(self.get_trades(conn),
                                                      self.get_opening_lots(conn))
            symbols = sorted(set(open_lots['symbol']) | set(closed['symbol']))
            divs = _rows(conn, _DIVIDENDS_SQL, (symbols, self.as_of.date()),
                         ['symbol', 'ex_date', 'amount']) if symbols else \
                pd.DataFrame(columns=['symbol', 'ex_date', 'amount'])
            divs['amount'] = _num(divs['amount'])
            open_lots, closed, events = attach_dividends(open_lots, closed, divs, self.as_of)
            self._lots = (open_lots, closed, unmatched)
            self._dividend_events = events
        return self._lots

    def get_unmatched(self, conn=None) -> pd.DataFrame:
        """Sells (or parts) with no earlier buy: data gaps (D3), not shorts."""
        return self.get_lots(conn)[2]

    def get_dividend_events(self, conn=None) -> pd.DataFrame:
        self.get_lots(conn)
        return self._dividend_events

    def get_holdings(self, conn=None) -> pd.DataFrame:
        if self._holdings is None:
            conn = conn or self.conn
            open_lots = self.get_lots(conn)[0]
            symbols = sorted(open_lots['symbol'].unique())
            px = _rows(conn, _LAST_CLOSE_SQL,
                       (symbols, self.bar_size, self.as_of.to_pydatetime()),
                       ['symbol', 'close', 'ts']) if symbols else \
                pd.DataFrame(columns=['symbol', 'close', 'ts'])
            px['close'] = _num(px['close'])
            self._holdings = holdings(open_lots, px)
        return self._holdings

    def get_closed_positions(self, conn=None) -> pd.DataFrame:
        return self.get_lots(conn)[1]

    def get_cash_transactions(self, conn=None) -> pd.DataFrame:
        """Stored cash transactions paid up to ``as_of`` (dividends, tax, …)."""
        if self._cash is None:
            df = _rows(conn or self.conn, _CASH_SQL, (self.as_of.date(),),
                       ['symbol', 'txn_type', 'amount', 'pay_date'])
            df['amount'] = _num(df['amount'])
            self._cash = df
        return self._cash

    def get_dividends_received(self, conn=None) -> pd.DataFrame:
        """Cash received and withheld per symbol vs entitled income (D6)."""
        conn = conn or self.conn
        return dividends_received(self.get_cash_transactions(conn),
                                  self.get_dividend_events(conn))

    # -- summaries -----------------------------------------------------
    def realized_pl(self, conn=None, by: str = 'symbol') -> pd.DataFrame:
        return realized_summary(self.get_closed_positions(conn), by)

    def unrealized_pl(self, conn=None) -> float:
        """Sum over priced holdings; NaN holdings are left out (see ``price_missing``)."""
        return float(self.get_holdings(conn)['unrealized'].sum(min_count=1))

    def get_performance_stats(self, conn=None) -> dict:
        return performance_stats(self.get_closed_positions(conn))

    def summary(self, conn=None) -> dict:
        """Headline numbers plus the completeness flags.

        ``realized``/``unrealized`` are price P&L (gross); ``fees`` are the
        closed slices' commissions and ``realized_net`` their difference;
        ``open_fees`` are buy commissions on shares still held. ``dividends``
        is entitled income; ``dividends_received``/``withholding`` are cash.
        """
        h = self.get_holdings(conn)
        open_lots, closed, unmatched = self.get_lots(conn)
        recv = self.get_dividends_received(conn)
        # Known fees only; ``fees_missing`` counts what's left out.
        fees = float(closed['fees'].sum()) if len(closed) else 0.0
        return {
            'as_of': self.as_of,
            'trades': int(len(self.get_trades(conn))),
            'holdings': int(len(h)),
            'market_value': float(h['market_value'].sum(min_count=1)) if len(h) else 0.0,
            'cost_basis': float(h['cost_basis'].sum()) if len(h) else 0.0,
            'unrealized': self.unrealized_pl(conn) if len(h) else 0.0,
            'realized': float(closed['realized'].sum()),
            'fees': fees,
            'realized_net': float(closed['realized'].sum()) - fees,
            'fees_missing': int(closed['fees'].isna().sum() + open_lots['fees'].isna().sum()),
            'open_fees': float(open_lots['fees'].sum()) if len(open_lots) else 0.0,
            'dividends_received': float(recv['received'].sum()) if len(recv) else 0.0,
            'withholding': float(recv['withholding'].sum()) if len(recv) else 0.0,
            'dividends': float(closed['dividends'].sum() + open_lots['dividends'].sum()),
            'unmatched_sells': int(len(unmatched)),
            'unmatched_shares': float(unmatched['qty'].sum()),
            'unpriced': sorted(h.loc[h['price_missing'], 'symbol']) if len(h) else [],
            'synthetic_lots': int(open_lots['synthetic'].sum()) if len(open_lots) else 0,
        }
