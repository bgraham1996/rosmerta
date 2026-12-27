"""One basis per fiscal year (financials-coverage D11): restated years, mixed tags
and the Q4 derived from them. Synthetic companyfacts; no DB, no network."""
import copy
import itertools

import pytest

from price_retrival import edgar_basis as eb
from price_retrival.edgar_api import EdgarFundamentalsFetcher

REV, ALT = 'RevenueFromContractWithCustomerExcludingAssessedTax', 'Revenues'
NI, SGA = 'NetIncomeLoss', 'SellingGeneralAndAdministrativeExpense'
ENDS = {'Q1': ('01-01', '03-31'), 'Q2': ('04-01', '06-30'), 'Q3': ('07-01', '09-30'),
        'Q4': ('10-01', '12-31'), 'FY': ('01-01', '12-31')}
TAGS = {'revenue': [REV, ALT], 'net_income': [NI], 'sga_expense': [SGA]}


def filing(filed, form, values):
    """Facts of one filing: ``{(tag, year, period): value}``."""
    return [(tag, {'start': f'{y}-{ENDS[p][0]}', 'end': f'{y}-{ENDS[p][1]}', 'val': v,
                   'form': form, 'filed': filed, 'accn': filed})
            for (tag, y, p), v in values.items()]


def facts(*filings):
    gaap = {}
    for tag, f in itertools.chain(*filings):
        gaap.setdefault(tag, {'units': {'USD': []}})['units']['USD'].append(f)
    return {'facts': {'us-gaap': gaap}}


def year(y, quarters=(100, 100, 100), annual=400, tag=REV):
    """A year as first reported: three 10-Qs, then the 10-K."""
    out = [filing(f'{y}-{m}-20', '10-Q', {(tag, y, q): v})
           for m, q, v in zip(('04', '07', '10'), ('Q1', 'Q2', 'Q3'), quarters)]
    return out + [filing(f'{y + 1}-02-10', '10-K', {(tag, y, 'FY'): annual})]


@pytest.fixture
def fetch(monkeypatch):
    f = EdgarFundamentalsFetcher(db_config=None, user_agent='test')
    monkeypatch.setattr(f, 'resolve_ticker', lambda t: {'cik': 1, 'cik_padded': '1', 'name': 'T'})

    def run(company, **attrs):
        for k, v in attrs.items():
            setattr(f, k, v)
        monkeypatch.setattr(f, '_fetch_company_facts', lambda c: company)
        rows = f.get_fundamentals('T', save_to_db=False, fill_from_filings=False)
        return {(r['fiscal_year'], r['period_type']): r for r in rows}, f.last_basis_report
    return run


def test_year_restated_without_its_quarters_stays_as_first_reported(fetch):
    # MMM 2022: the 2024 10-K restates the year only.
    company = facts(*year(2022), filing('2025-02-05', '10-K', {(REV, 2022, 'FY'): 302}))
    old, _ = fetch(company, settle_basis=False)
    assert old[2022, 'Q4']['revenue'] == 2
    new, report = fetch(company, settle_basis=True)
    # The full-year row keeps the restated figure; the quarters add up to the original.
    assert (new[2022, 'FY']['revenue'], new[2022, 'Q4']['revenue']) == (302, 100)
    assert report == {'2022-12-31': 'restated'}


def test_newest_whole_restatement_wins_and_a_lone_quarter_is_ignored(fetch):
    # HON: the 10-K restates everything, then a later 10-Q restates Q3 alone.
    company = facts(
        *year(2025),
        filing('2026-02-17', '10-K', {(REV, 2025, 'Q1'): 90, (REV, 2025, 'Q2'): 90,
                                      (REV, 2025, 'Q3'): 90, (REV, 2025, 'FY'): 360}),
        filing('2026-10-22', '10-Q', {(REV, 2025, 'Q3'): 50}))
    new, _ = fetch(company)
    assert [new[2025, p]['revenue'] for p in ('Q1', 'Q2', 'Q3', 'Q4', 'FY')] == [90, 90, 90, 90, 360]


def test_costs_never_restated_go_empty_but_net_income_stays(fetch):
    first = {(SGA, 2024, 'Q1'): 20, (NI, 2024, 'Q1'): 10}
    company = facts(
        *year(2024), filing('2024-04-20', '10-Q', first),
        filing('2026-02-17', '10-K', {(REV, 2024, 'Q1'): 80, (REV, 2024, 'Q2'): 80,
                                      (REV, 2024, 'Q3'): 80, (REV, 2024, 'FY'): 320}))
    new, _ = fetch(company)
    q1 = new[2024, 'Q1']
    assert (q1['revenue'], q1['sga_expense'], q1['net_income']) == (80, None, 10)


def test_tag_without_a_full_year_is_set_aside(fetch):
    # MA 2022: a gross tag in the 10-Qs only, listed first.
    quarters = [filing(f'2022-{m}-21', '10-Q', {(REV, 2022, q): 155})
                for m, q in (('04', 'Q1'), ('07', 'Q2'), ('10', 'Q3'))]
    company = facts(*year(2022, tag=ALT), *quarters)
    old, _ = fetch(company, settle_basis=False)
    assert old[2022, 'Q4']['revenue'] == -65
    new, report = fetch(company, settle_basis=True)
    assert (new[2022, 'Q1']['revenue'], new[2022, 'Q4']['revenue']) == (100, 100)
    assert report == {'2022-12-31': 'tags'}


def test_unmatched_year_leaves_q4_empty_except_net_income(fetch):
    # The 10-K already leaves the sold business out; nobody restates the quarters.
    ni = [filing(f'2023-{m}-20', '10-Q', {(NI, 2023, q): 10})
          for m, q in (('04', 'Q1'), ('07', 'Q2'), ('10', 'Q3'))]
    company = facts(*year(2023, annual=250), *ni, filing('2024-02-10', '10-K', {(NI, 2023, 'FY'): 45}))
    new, report = fetch(company)
    q4 = new[2023, 'Q4']
    assert report == {'2023-12-31': 'unmatched'}
    assert (q4['revenue'], q4['net_income'], q4['net_margin']) == (None, 15, None)
    assert new[2023, 'FY']['revenue'] == 250


def test_lumpy_year_with_a_trivial_restatement_keeps_its_q4(fetch):
    # MRNA 2020: 71% of revenue in Q4, and Q2 revised slightly a year later.
    company = facts(*year(2020, (8, 66, 158), 803), filing('2021-08-05', '10-Q', {(REV, 2020, 'Q2'): 67}))
    new, report = fetch(company)
    assert new[2020, 'Q4']['revenue'] == 803 - 8 - 66 - 158
    assert report == {'2020-12-31': 'restated'}


def test_negative_derived_cost_is_left_empty(fetch):
    sga = [filing(f'2023-{m}-20', '10-Q', {(SGA, 2023, q): 30})
           for m, q in (('04', 'Q1'), ('07', 'Q2'), ('10', 'Q3'))]
    company = facts(*year(2023), *sga, filing('2024-02-10', '10-K', {(SGA, 2023, 'FY'): 5}))
    new, _ = fetch(company)
    assert (new[2023, 'Q4']['revenue'], new[2023, 'Q4']['sga_expense']) == (100, None)


def test_seasonal_q4_share_comes_from_ordinary_years():
    # SMG-like: Q4 is 10% of a normal year, so a restated year is judged by that.
    ordinary = [f for y in (2019, 2020, 2021) for f in year(y, (120, 120, 120), 400)]
    company = facts(*ordinary, *year(2022, (120, 120, 120), 400),
                    filing('2024-02-10', '10-K', {(REV, 2022, 'FY'): 480}))
    out, report = eb.one_basis(company, TAGS)
    kept = [f['val'] for f in out['facts']['us-gaap'][REV]['units']['USD']
            if f['end'] == '2022-12-31']
    assert kept == [400] and report == {'2022-12-31': 'restated'}


def test_ordinary_facts_come_back_untouched_and_input_is_never_changed():
    plain = facts(*year(2023))
    assert eb.one_basis(plain, TAGS) == (plain, {})
    company = facts(*year(2022), filing('2025-02-05', '10-K', {(REV, 2022, 'FY'): 302}))
    before = copy.deepcopy(company)
    eb.one_basis(company, TAGS)
    assert company == before
    assert eb.one_basis({'facts': {}}, TAGS) == ({'facts': {}}, {})


def test_shell_company_year_is_one_year():
    # VTRS 2019: a zero year from February, then the predecessor's full year.
    f = {'form': '10-K', 'filed': 'x', 'accn': 'x', 'val': 0}
    gaap = {REV: {'units': {'USD': [{**f, 'start': '2019-02-14', 'end': '2019-12-31'},
                                    {**f, 'start': '2019-01-01', 'end': '2019-12-31'}]}}}
    assert [tuple(map(str, y)) for y in eb.fiscal_years(gaap, [REV])] == [('2019-01-01', '2019-12-31')]
