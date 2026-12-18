"""Portfolio phase 3: commissions, cash dividends received, saved Flex reports.

Design: project/design/portfolio-analytics.md, Decisions 4 (fees) and 6
(dividends). DB- and network-free: the Flex side uses tiny fakes, the
analysis side pure DataFrames.
"""

from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import pytest

from data_models import portfolio as pf
from price_retrival import trades_api
from price_retrival.trades_api import (IBTradesFetcher, load_report_file,
                                       normalise_commission, parse_cash_transactions)


def _dt(y, m, d, h=15):
    return datetime(y, m, d, h, tzinfo=timezone.utc)


def _trades(rows):
    """rows: (trade_id, symbol, side, qty, price, dt, commission)."""
    return pd.DataFrame(rows, columns=pf.TRADE_COLUMNS + ['commission'])


# ------------------------------------------------------------------ fees (D4)
def test_fees_are_spread_per_share_across_fifo_slices():
    trades = _trades([
        (1, 'AAA', 'BUY', 10, 100.0, _dt(2025, 1, 2), 1.0),
        (2, 'AAA', 'SELL', 4, 110.0, _dt(2025, 2, 3), 1.0),
        (3, 'AAA', 'SELL', 6, 120.0, _dt(2025, 3, 3), 1.0),
    ])
    open_lots, closed, unmatched = pf.fifo_match(trades)
    assert open_lots.empty and unmatched.empty
    # slice 1: 4 x 0.10 buy fee + the whole 1.00 sell fee; slice 2: 6 x 0.10 + 1.00
    assert closed['fees'].tolist() == pytest.approx([1.4, 1.6])
    assert closed['fees'].sum() == pytest.approx(3.0)          # every commission, once
    assert closed['realized'].tolist() == pytest.approx([40.0, 120.0])
    assert closed['realized_net'].tolist() == pytest.approx([38.6, 118.4])


def test_open_lot_keeps_its_share_of_the_buy_fee():
    trades = _trades([
        (1, 'PFE', 'BUY', 10, 25.0, _dt(2025, 1, 2), 2.0),
        (2, 'PFE', 'SELL', 4, 27.0, _dt(2025, 2, 3), 1.0),
    ])
    open_lots, closed, _ = pf.fifo_match(trades)
    assert open_lots['fees'].tolist() == pytest.approx([1.2])  # 6 shares x 0.20
    assert closed['fees'].tolist() == pytest.approx([1.8])     # 4 x 0.20 + 1.00
    h = pf.holdings(open_lots, pd.DataFrame({'symbol': ['PFE'], 'close': [26.0],
                                              'ts': [_dt(2025, 3, 1)]}))
    assert h.loc[0, 'fees'] == pytest.approx(1.2)


def test_unknown_commission_gives_nan_fees_never_zero():
    trades = _trades([
        (1, 'BBB', 'BUY', 3, 50.0, _dt(2025, 1, 6), None),
        (2, 'BBB', 'SELL', 3, 60.0, _dt(2025, 2, 10), 1.0),
    ])
    _, closed, _ = pf.fifo_match(trades)
    assert np.isnan(closed.loc[0, 'fees']) and np.isnan(closed.loc[0, 'realized_net'])
    s = pf.realized_summary(closed, by='total')
    assert np.isnan(s.loc[0, 'fees']) and s.loc[0, 'realized'] == pytest.approx(30.0)
    stats = pf.performance_stats(closed)
    assert stats['fees_missing'] == 1


def test_trades_without_a_commission_column_still_match():
    trades = pd.DataFrame([(1, 'AAA', 'BUY', 10, 40.0, _dt(2025, 1, 6)),
                           (2, 'AAA', 'SELL', 10, 44.0, _dt(2025, 3, 3))],
                          columns=pf.TRADE_COLUMNS)
    _, closed, _ = pf.fifo_match(trades)
    assert closed.loc[0, 'realized'] == pytest.approx(40.0)
    assert np.isnan(closed.loc[0, 'fees'])


def test_realized_summary_nets_fees():
    trades = _trades([
        (1, 'AAA', 'BUY', 10, 100.0, _dt(2025, 1, 2), 1.0),
        (2, 'AAA', 'SELL', 10, 110.0, _dt(2025, 2, 3), 1.0),
    ])
    _, closed, _ = pf.fifo_match(trades)
    s = pf.realized_summary(closed, by='symbol')
    row = s.iloc[0]
    assert (row['realized'], row['fees'], row['realized_net']) == pytest.approx((100.0, 2.0, 98.0))
    assert row['net_return_pct'] == pytest.approx(98.0 / 1000.0)


# --------------------------------------------------------- dividends (D6)
def test_dividends_received_vs_entitled():
    cash = pd.DataFrame([
        ('AAA', 'dividend', 4.00, date(2025, 4, 1)),
        ('AAA', 'withholding_tax', -0.60, date(2025, 4, 1)),
        ('BBB', 'dividend', 2.40, date(2025, 5, 15)),
        ('BBB', 'withholding_tax', -0.36, date(2025, 5, 15)),
        ('XYZ', 'other', 5.0, date(2025, 11, 1)),          # ignored type
    ], columns=['symbol', 'txn_type', 'amount', 'pay_date'])
    events = pd.DataFrame([
        ('AAA', date(2025, 3, 14), 10, 0.40, 4.00, False),
        ('CCC', date(2025, 4, 10), 5, 0.40, 2.00, False),  # entitled, not yet paid
    ], columns=['symbol', 'ex_date', 'shares', 'amount', 'income', 'closed'])
    r = pf.dividends_received(cash, events).set_index('symbol')
    assert list(r.index) == ['AAA', 'BBB', 'CCC']
    assert r.loc['AAA', ['received', 'withholding', 'net', 'entitled', 'difference']].tolist() \
        == pytest.approx([4.00, -0.60, 3.40, 4.00, 0.0])
    assert r.loc['BBB', 'entitled'] == 0.0 and r.loc['BBB', 'payments'] == 1
    assert r.loc['CCC', 'received'] == 0.0 and r.loc['CCC', 'difference'] == pytest.approx(-2.00)


def test_dividends_received_with_no_cash_rows():
    empty = pd.DataFrame(columns=['symbol', 'txn_type', 'amount', 'pay_date'])
    assert pf.dividends_received(empty, None).empty


# ------------------------------------------------------ Flex parsing (pure)
def test_normalise_commission():
    assert normalise_commission('-1.25') == pytest.approx(1.25)
    assert normalise_commission(-2) == 2.0
    assert normalise_commission('0') == 0.0
    assert normalise_commission(None) is None and normalise_commission('') is None
    assert normalise_commission('abc') is None and normalise_commission(float('nan')) is None


def test_parse_cash_transactions():
    raw = pd.DataFrame([
        {'symbol': 'AAA', 'conid': '1001', 'listingExchange': 'NYSE', 'type': 'Dividends',
         'amount': '4.00', 'currency': 'USD', 'dateTime': '20250401', 'exDate': '20250314',
         'description': 'AAA CASH DIVIDEND', 'transactionID': '111', 'levelOfDetail': 'DETAIL'},
        {'symbol': 'AAA', 'conid': '1001', 'listingExchange': 'NYSE', 'type': 'Withholding Tax',
         'amount': '-0.60', 'currency': 'USD', 'dateTime': '20250401;000000', 'exDate': '',
         'description': 'AAA US TAX', 'transactionID': '112', 'levelOfDetail': 'DETAIL'},
        {'symbol': 'AAA', 'conid': '1001', 'listingExchange': 'NYSE', 'type': 'Dividends',
         'amount': '4.00', 'currency': 'USD', 'dateTime': '20250401', 'exDate': '20250314',
         'description': 'summary', 'transactionID': '', 'levelOfDetail': 'SUMMARY'},
        {'symbol': '', 'conid': '', 'listingExchange': '', 'type': 'Broker Interest Received',
         'amount': '0.12', 'currency': 'USD', 'dateTime': '', 'settleDate': '20250505',
         'exDate': '', 'description': 'interest', 'transactionID': '113',
         'levelOfDetail': 'DETAIL'},
    ])
    c = parse_cash_transactions(raw)
    assert list(c.columns) == trades_api.CASH_COLUMNS
    assert len(c) == 3                                     # SUMMARY row dropped
    assert c['txn_type'].tolist() == ['dividend', 'withholding_tax', 'other']
    assert c['amount'].tolist() == pytest.approx([4.00, -0.60, 0.12])
    assert c['pay_date'].tolist() == [date(2025, 4, 1), date(2025, 4, 1), date(2025, 5, 5)]
    assert c.loc[0, 'ex_date'] == date(2025, 3, 14) and c.loc[1, 'ex_date'] is None
    assert c['source_id'].tolist() == ['111', '112', '113']
    assert c.loc[2, 'symbol'] is None


_XML = """<FlexQueryResponse queryName="q" type="AF"><FlexStatements count="1">
<FlexStatement accountId="X" fromDate="20250416" toDate="20260416" period="" whenGenerated="20261218;072632">
<Trades>
<Trade assetCategory="STK" symbol="AAA" conid="1001" listingExchange="NYSE" buySell="BUY"
 quantity="10" tradePrice="40" dateTime="20250106;100000" tradeID="9001"
 ibCommission="-1.25" ibCommissionCurrency="USD" />
</Trades>
<CashTransactions>
<CashTransaction assetCategory="STK" symbol="AAA" conid="1001" listingExchange="NYSE"
 type="Dividends" amount="4.00" currency="USD" dateTime="20250401" exDate="20250314"
 transactionID="111" levelOfDetail="DETAIL" description="AAA CASH DIVIDEND" />
</CashTransactions>
</FlexStatement></FlexStatements></FlexQueryResponse>"""


def test_load_report_file(tmp_path):
    p = tmp_path / "flex.xml"
    p.write_text(_XML)
    rep = load_report_file(p)
    assert {'Trade', 'CashTransaction'} <= set(rep.topics())
    assert rep.df('Trade').loc[0, 'ibCommission'] == pytest.approx(-1.25)
    bad = tmp_path / "bad.xml"
    bad.write_text("<FlexStatementResponse><Status>Fail</Status></FlexStatementResponse>")
    with pytest.raises(ValueError):
        load_report_file(bad)


# ------------------------------------------------- persistence (fake DB)
class _FakeCur:
    def __init__(self, db):
        self.db, self.rowcount, self._one = db, 0, None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        s = ' '.join(sql.split())
        self.rowcount = 0
        if s.startswith('INSERT INTO transaction'):
            self.db['next_tx'] += 1
            self._one = (self.db['next_tx'],)
        elif s.startswith('INSERT INTO trade'):
            self.db['trades'][params[6]] = {'commission': params[7], 'ccy': params[8]}
            self.rowcount = 1
        elif s.startswith('UPDATE trade SET commission'):
            row = self.db['trades'].get(params[2])
            if row is not None and row['commission'] is None:
                row['commission'], row['ccy'] = params[0], params[1]
                self.rowcount = 1
        elif s.startswith('INSERT INTO cash_transaction'):
            key = params[7]
            if key not in self.db['cash']:
                self.db['cash'][key] = params
                self.rowcount = 1
        else:
            raise AssertionError(s)

    def fetchone(self):
        return self._one


class _FakeConn:
    closed = False

    def __init__(self, db):
        self.db = db

    def cursor(self):
        return _FakeCur(self.db)

    def commit(self):
        pass

    def rollback(self):
        pass


@pytest.fixture
def fetcher():
    db = {'next_tx': 0, 'cash': {},
          'trades': {'9001': {'commission': None, 'ccy': None}}}   # stored before ibCommission
    f = IBTradesFetcher(token='t', query_id='q', db_config={'host': 'fake'})
    f.db_conn = _FakeConn(db)
    f._existing_trade_ids = lambda: set(db['trades'])
    f._get_or_create_stock = lambda *a, **k: 1
    return f, db


def test_saved_report_backfills_commission_and_stores_cash(fetcher, tmp_path):
    f, db = fetcher
    p = tmp_path / "flex.xml"
    p.write_text(_XML)
    df, summary = f.get_trades(save_to_db=True, report=load_report_file(p))
    assert len(df) == 1
    assert summary['skipped_duplicate'] == 1 and summary['commission_backfilled'] == 1
    assert db['trades']['9001']['commission'] == pytest.approx(1.25)
    assert summary['cash_inserted'] == 1 and summary['cash_skipped'] == 0
    # Loading the same report again changes nothing.
    _, again = f.get_trades(save_to_db=True, report=load_report_file(p))
    assert again['commission_backfilled'] == 0
    assert again['cash_inserted'] == 0 and again['cash_skipped'] == 1


def test_new_trade_is_inserted_with_its_commission(fetcher):
    f, db = fetcher
    df = pd.DataFrame([{'assetCategory': 'STK', 'symbol': 'BBB', 'conid': '1',
                        'listingExchange': 'NYSE', 'buySell': 'BUY', 'quantity': '3',
                        'tradePrice': '50.0', 'dateTime': '20250106;100000',
                        'tradeID': '9002', 'ibCommission': '-1.10',
                        'ibCommissionCurrency': 'USD'}])
    summary = f._save_trades_to_db(df)
    assert summary['inserted'] == 1
    assert db['trades']['9002'] == {'commission': pytest.approx(1.10), 'ccy': 'USD'}


# ------------------------------------------------- opening lots (D3B)
class _BookCur:
    def __init__(self, db):
        self.db, self.rows = db, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        s = ' '.join(sql.split())
        if 'FROM trade t' in s:
            self.rows = [r for r in self.db['trades'] if r[5] <= params[0]]
        elif 'FROM opening_lot' in s:
            self.rows = [r for r in self.db['opening'] if r[3] <= params[0]]
        elif 'FROM price_bars' in s:
            self.rows = [r for r in self.db['closes'] if r[0] in params[0]]
        elif 'FROM dividends' in s or 'FROM cash_transaction' in s:
            self.rows = []
        else:
            raise AssertionError(s)

    def fetchall(self):
        return list(self.rows)


class _BookConn:
    def __init__(self, db):
        self.db = db

    def cursor(self):
        return _BookCur(self.db)


def test_transferred_in_shares_come_from_opening_lot_table():
    """Shares transferred in from another broker: 20 shares, no buy row. The
    two later sells match the opening lot, and 11 shares stay open."""
    db = {
        'trades': [(1, 'XYZ', 'SELL', 5, 300.0, _dt(2025, 6, 2), 1.0),
                   (2, 'XYZ', 'SELL', 4, 250.0, _dt(2025, 9, 1), 1.0)],
        'opening': [('XYZ', 20, 200.0, _dt(2025, 1, 2, 0), 0.0, 'ib_avg_cost')],
        'closes': [('XYZ', 210.0, _dt(2025, 12, 1, 20))],
    }
    p = pf.Portfolio(_BookConn(db), as_of='2025-12-18')
    open_lots, closed, unmatched = p.get_lots()
    assert unmatched.empty
    assert closed['qty'].tolist() == [5, 4] and closed['synthetic_open'].all()
    assert closed['realized'].tolist() == pytest.approx([5 * 100.0, 4 * 50.0])
    assert closed['fees'].tolist() == pytest.approx([1.0, 1.0])     # vest/transfer: no buy fee
    h = p.get_holdings()
    assert h.loc[0, 'qty'] == 11 and h.loc[0, 'synthetic_lots'] == 1
    assert p.summary()['fees_missing'] == 0


def test_opening_lot_after_as_of_is_ignored():
    db = {'trades': [], 'closes': [],
          'opening': [('XYZ', 20, 200.0, _dt(2025, 1, 2, 0), 0.0, 'ib_avg_cost')]}
    p = pf.Portfolio(_BookConn(db), as_of='2024-12-01')
    assert p.get_opening_lots().empty and p.get_holdings().empty
