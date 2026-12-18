"""Derived EDGAR columns (financials-coverage design D2, D3, D4 b, D5).

Network- and DB-free, on synthetic companyfacts run through the real
``XBRL_TAG_MAP`` and ``COMPONENT_TAGS``.
"""
import pytest

from price_retrival import edgar_api
from price_retrival.edgar_api import (
    EdgarFundamentalsFetcher,
    derive_fields,
    total_debt_from,
)


@pytest.fixture
def fetcher():
    return EdgarFundamentalsFetcher(db_config=None, user_agent="test test@example.com")


# --- D4 (b): total borrowings ------------------------------------------------
@pytest.mark.parametrize("components, expected", [
    ({}, None),
    ({'debt_combined': 900, 'ltd_incl_current': 1}, 900),              # combined wins
    ({'ltd_incl_current': 500}, 500),
    ({'ltd_incl_current': 500, 'short_term_borrowings': 50}, 550),
    ({'ltd_incl_current': 500, 'commercial_paper': 30}, 530),
    ({'ltd_incl_current': 500, 'short_term_borrowings': 50,
      'commercial_paper': 30}, 550),                                     # CP inside STB
    ({'ltd_noncurrent': 400, 'ltd_current': 60}, 460),                  # KO/DUK after the switch
    ({'ltd_noncurrent': 400, 'ltd_current': 60, 'commercial_paper': 30}, 490),
    ({'ltd_noncurrent': 400, 'debt_current': 120, 'ltd_current': 60,
      'short_term_borrowings': 50}, 520),                                # DebtCurrent replaces both
    ({'short_term_borrowings': 70}, 70),
    ({'debt_current': 120}, 120),
])
def test_total_debt_from(components, expected):
    assert total_debt_from(components) == expected


# --- D2 / D5 ------------------------------------------------------------------
def test_liabilities_derived_only_when_not_tagged():
    r = derive_fields({'total_equity': 300}, {'liabilities_and_equity': 1000})
    assert r['total_liabilities'] == 700
    r = derive_fields({'total_equity': 300},
                      {'liabilities_and_equity': 1000, 'equity_incl_nci': 320})
    assert r['total_liabilities'] == 680                                # NCI equity preferred
    r = derive_fields({'total_liabilities': 650, 'total_equity': 300},
                      {'liabilities_and_equity': 1000})
    assert r['total_liabilities'] == 650                                # tagged wins
    assert derive_fields({}, {'liabilities_and_equity': 1000}).get('total_liabilities') is None


def test_gross_profit_derived_from_cost_incl_da():
    r = derive_fields({'revenue': 100}, {'cost_of_revenue_incl_da': 60})
    assert r['gross_profit'] == 40
    r = derive_fields({'revenue': 100, 'gross_profit': 45}, {'cost_of_revenue_incl_da': 60})
    assert r['gross_profit'] == 45                                      # tagged wins
    r = derive_fields({'revenue': 100, 'cost_of_revenue': 55}, {})
    assert r.get('gross_profit') is None                                # ex-D&A cost only


def test_single_tag_debt_kept_when_no_component():
    r = derive_fields({'total_debt': 10}, {})
    assert r['total_debt'] == 10


# --- End to end through get_fundamentals ------------------------------------
def _dur(start, end, val, form='10-Q'):
    return {'start': start, 'end': end, 'val': val, 'form': form, 'filed': '2026-02-01'}


def _inst(end, val, form='10-Q'):
    return {'end': end, 'val': val, 'form': form, 'filed': '2026-02-01'}


def _run(fetcher, monkeypatch, tags):
    facts_json = {'facts': {'us-gaap': {t: {'units': {'USD': f}} for t, f in tags.items()}}}
    monkeypatch.setattr(fetcher, 'resolve_ticker',
                        lambda t: {'cik': 1, 'cik_padded': '0000000001', 'name': 'Shape Co'})
    monkeypatch.setattr(fetcher, '_fetch_company_facts', lambda cik: facts_json)
    recs = fetcher.get_fundamentals('SHAPE', save_to_db=False)
    return {(r['period_type'], r['fiscal_year']): r for r in recs}


def test_ko_shaped_company_end_to_end(fetcher, monkeypatch):
    """No `Liabilities` tag, noncurrent + current debt with commercial paper,
    and a cost line but no GrossProfit."""
    got = _run(fetcher, monkeypatch, {
        'Revenues': [_dur('2025-01-01', '2025-03-31', 100)],
        'CostOfGoodsAndServicesSold': [_dur('2025-01-01', '2025-03-31', 40)],
        'LiabilitiesAndStockholdersEquity': [_inst('2025-03-31', 1000)],
        'StockholdersEquity': [_inst('2025-03-31', 250)],
        'StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest':
            [_inst('2025-03-31', 260)],
        'LongTermDebtNoncurrent': [_inst('2025-03-31', 400)],
        'LongTermDebtCurrent': [_inst('2025-03-31', 50)],
        'CommercialPaper': [_inst('2025-03-31', 30)],
    })
    q = got[('Q1', 2025)]
    assert q['total_liabilities'] == 740                               # 1000 − 260, not 1000
    assert q['total_debt'] == 480                                      # 400 + 50 + 30
    assert q['gross_profit'] == 60
    assert q['gross_margin'] == pytest.approx(0.6)
    assert q['debt_to_equity'] == pytest.approx(480 / 250, abs=1e-4)


def test_broker_net_revenue_wins(fetcher, monkeypatch):
    """IBKR-shaped: contract revenue is commissions only; net revenues win."""
    got = _run(fetcher, monkeypatch, {
        'RevenueFromContractWithCustomerExcludingAssessedTax':
            [_dur('2025-01-01', '2025-12-31', 2440, '10-K')],
        'RevenuesNetOfInterestExpense': [_dur('2025-01-01', '2025-12-31', 6205, '10-K')],
    })
    assert got[('FY', 2025)]['revenue'] == 6205


def test_tag_map_no_longer_stores_assets_as_liabilities():
    assert 'LiabilitiesAndStockholdersEquity' not in edgar_api.XBRL_TAG_MAP['total_liabilities']
    assert edgar_api.XBRL_TAG_MAP['revenue'][0] == 'RevenuesNetOfInterestExpense'
