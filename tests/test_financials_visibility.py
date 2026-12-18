"""Financials-coverage visibility: ``tag_coverage`` / ``check edgar-tags`` (D7)
and the ``behind_filings`` finding (D6 a). Network- and DB-free."""
import pandas as pd
import pytest
from click.testing import CliRunner

from price_retrival import fundamentals_check as fc
from price_retrival.edgar_api import EdgarFundamentalsFetcher, tag_coverage


def _f(end, form='10-Q', start=None):
    d = {'end': end, 'val': 1, 'form': form, 'filed': '2026-01-01'}
    if start:
        d['start'] = start
    return d


FACTS = {'facts': {'us-gaap': {
    'RevenuesNetOfInterestExpense': {'units': {'USD': [_f('2025-03-31', start='2025-01-01'),
                                                       _f('2025-12-31', '10-K', '2025-01-01')]}},
    'NoninterestIncome': {'units': {'USD': [_f('2025-03-31', start='2025-01-01')]}},
    'LongTermDebtNoncurrent': {'units': {'USD': [_f('2025-03-31')]}},
    'CommercialPaper': {'units': {'USD': [_f('2025-03-31')]}},
    'OperatingLeaseLiability': {'units': {'USD': [_f('2025-03-31'), _f('2025-03-31', '8-K')]}},
}}}


def _rows(column=None):
    return {(c, t): (role, n, first, last) for c, t, role, n, first, last
            in tag_coverage(FACTS, column)}


def test_tag_coverage_roles():
    r = _rows()
    assert r[('revenue', 'RevenuesNetOfInterestExpense')] == ('mapped', 2, '2025-03-31', '2025-12-31')
    assert r[('revenue', 'NoninterestIncome')][0] == 'candidate'
    assert r[('total_debt', 'LongTermDebtNoncurrent')][0] == 'mapped'
    assert r[('total_debt', 'CommercialPaper')][0] == 'component'      # listed once
    assert r[('total_debt', 'OperatingLeaseLiability')][1] == 1         # 8-K fact ignored
    # mapped tags the company doesn't use are listed with 0 facts
    assert r[('revenue', 'Revenues')] == ('mapped', 0, None, None)
    # absent candidates are left out
    assert ('revenue', 'ElectricUtilityRevenue') not in r


def test_tag_coverage_component_rows_and_filter():
    rows = tag_coverage(FACTS, 'total_debt')
    assert {r[0] for r in rows} == {'total_debt'}
    triples = [r[:3] for r in rows]
    assert ('total_debt', 'CommercialPaper', 'component') in triples
    assert ('total_debt', 'LongTermDebtNoncurrent', 'component') not in triples  # already mapped


def test_latest_periodic_filing(monkeypatch):
    f = EdgarFundamentalsFetcher(db_config=None, user_agent='t t@example.com')
    monkeypatch.setattr(f, 'resolve_ticker', lambda t: {'cik': 1, 'cik_padded': '0000000001'})

    class Resp:
        def json(self):
            return {'filings': {'recent': {
                'form': ['8-K', '10-Q', '10-K'],
                'reportDate': ['2026-11-01', '2026-09-30', '2025-12-31'],
                'filingDate': ['2026-11-02', '2026-11-05', '2026-02-26']}}}

    monkeypatch.setattr(f, '_throttled_get', lambda url: Resp())
    assert f.latest_periodic_filing('DUK') == ('2026-09-30', '10-Q', '2026-11-05')
    monkeypatch.setattr(f, 'resolve_ticker', lambda t: None)
    assert f.latest_periodic_filing('ZZZ') is None


def test_behind_filings_finding():
    rows = pd.DataFrame({
        'symbol': ['DUK', 'AAPL'], 'period_end': pd.to_datetime(['2026-03-31', '2026-09-26']),
        'period_type': ['Q1', 'Q4'], 'fiscal_year': [2026, 2026],
        **{c: [1.0, 1.0] for c in fc.FIELD_COLUMNS}})
    filings = {'DUK': ('2026-09-30', '10-Q', '2026-11-05'),
               'AAPL': ('2026-09-26', '10-K', '2026-10-31')}
    issues = fc.find_issues(rows, ['DUK', 'AAPL'], as_of='2026-12-18', filings=filings)
    behind = issues[issues['kind'] == fc.BEHIND_FILINGS]
    assert behind['symbol'].tolist() == ['DUK']
    assert 'stored to 2026-03-31' in behind['detail'].iloc[0]
    none = fc.find_issues(rows, ['DUK', 'AAPL'], as_of='2026-12-18')
    assert fc.BEHIND_FILINGS not in set(none['kind'])
    assert fc.BEHIND_FILINGS in fc.summarise(issues, ['DUK', 'AAPL']).columns


def test_cli_edgar_tags(monkeypatch):
    import main
    from price_retrival import edgar_api
    monkeypatch.setattr(edgar_api.EdgarFundamentalsFetcher, 'resolve_ticker',
                        lambda self, t: {'cik': 1, 'cik_padded': '0000000001', 'name': 'Shape Co'})
    monkeypatch.setattr(edgar_api.EdgarFundamentalsFetcher, '_fetch_company_facts',
                        lambda self, cik: FACTS)
    monkeypatch.setattr(main, 'email', 't t@example.com')
    res = CliRunner().invoke(main.cli, ['--no-log-file', 'check', 'edgar-tags', 'SHAPE',
                                        '--column', 'revenue'], env={'COLUMNS': '160'})
    assert res.exit_code == 0, res.output
    assert 'RevenuesNetOfInterestExpense' in res.output and 'candidate' in res.output
    assert 'ElectricUtilityRevenue' not in res.output
