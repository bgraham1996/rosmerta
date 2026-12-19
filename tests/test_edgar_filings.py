"""EDGAR filing fallback (``price_retrival/edgar_filings.py``). Network- and DB-free:
a synthetic XBRL instance and a fake SEC behind the fetcher's throttle."""
import pytest

from price_retrival import edgar_filings as ef
from price_retrival.edgar_api import EdgarFundamentalsFetcher

INSTANCE = b"""<?xml version="1.0" encoding="utf-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:us-gaap="http://fasb.org/us-gaap/2025"
            xmlns:dei="http://xbrl.sec.gov/dei/2025"
            xmlns:duk="http://www.duke-energy.com/20260930"
            xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
            xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
            xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
  <xbrli:context id="Q3"><xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="YTD"><xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:startDate>2026-01-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="I"><xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period></xbrli:context>
  <xbrli:context id="SUB"><xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001</xbrli:identifier>
    <xbrli:segment><xbrldi:explicitMember dimension="dei:LegalEntityAxis">duk:CarolinasMember</xbrldi:explicitMember></xbrli:segment></xbrli:entity>
    <xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:unit id="usd"><xbrli:measure>iso4217:USD</xbrli:measure></xbrli:unit>
  <xbrli:unit id="shares"><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unit>
  <xbrli:unit id="eps"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:USD</xbrli:measure></xbrli:unitNumerator>
    <xbrli:unitDenominator><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unitDenominator></xbrli:divide></xbrli:unit>
  <us-gaap:Revenues contextRef="Q3" unitRef="usd" decimals="-6">9101000000</us-gaap:Revenues>
  <us-gaap:Revenues contextRef="SUB" unitRef="usd" decimals="-6">2000000000</us-gaap:Revenues>
  <us-gaap:NetIncomeLoss contextRef="Q3" unitRef="usd" decimals="-8">1600000000</us-gaap:NetIncomeLoss>
  <us-gaap:NetIncomeLoss contextRef="Q3" unitRef="usd" decimals="-6">1565000000</us-gaap:NetIncomeLoss>
  <us-gaap:NetCashProvidedByUsedInOperatingActivities contextRef="YTD" unitRef="usd" decimals="-6">7889000000</us-gaap:NetCashProvidedByUsedInOperatingActivities>
  <us-gaap:Assets contextRef="I" unitRef="usd" decimals="-6">203863000000</us-gaap:Assets>
  <us-gaap:EarningsPerShareDiluted contextRef="Q3" unitRef="eps" decimals="2">1.99</us-gaap:EarningsPerShareDiluted>
  <us-gaap:Goodwill contextRef="I" unitRef="usd" xsi:nil="true"/>
  <dei:EntityCommonStockSharesOutstanding contextRef="I" unitRef="shares" decimals="INF">780000000</dei:EntityCommonStockSharesOutstanding>
  <duk:CustomThing contextRef="Q3" unitRef="usd" decimals="-6">5</duk:CustomThing>
  <dei:DocumentType contextRef="Q3">10-Q</dei:DocumentType>
</xbrli:xbrl>
"""


def _units(parsed, tax, concept):
    return parsed['facts'][tax][concept]['units']


# --------------------------------------------------------------- parsing
def test_parse_instance_shape_and_filters():
    p = ef.parse_instance(INSTANCE, '10-Q', '2026-11-05', 'ACC-1')
    rev = _units(p, 'us-gaap', 'Revenues')['USD']
    assert rev == [{'start': '2026-07-01', 'end': '2026-09-30', 'val': 9101000000,
                    'form': '10-Q', 'filed': '2026-11-05', 'accn': 'ACC-1'}]   # subsidiary left out
    assert _units(p, 'us-gaap', 'Assets')['USD'][0] == {
        'end': '2026-09-30', 'val': 203863000000, 'form': '10-Q', 'filed': '2026-11-05',
        'accn': 'ACC-1'}                                                       # instant: no start
    assert _units(p, 'us-gaap', 'EarningsPerShareDiluted')['USD/shares'][0]['val'] == 1.99
    assert _units(p, 'dei', 'EntityCommonStockSharesOutstanding')['shares'][0]['val'] == 780000000
    assert 'Goodwill' not in p['facts']['us-gaap']                             # nil
    assert set(p['facts']) == {'us-gaap', 'dei'}                               # company taxonomy out
    assert 'DocumentType' not in p['facts']['dei']                             # non-numeric


def test_duplicate_fact_keeps_most_precise():
    p = ef.parse_instance(INSTANCE, '10-Q', '2026-11-05', 'ACC-1')
    ni = _units(p, 'us-gaap', 'NetIncomeLoss')['USD']
    assert len(ni) == 1 and ni[0]['val'] == 1565000000


def test_merge_and_newest_period_end():
    cf = {'facts': {'us-gaap': {'Revenues': {'units': {'USD': [
        {'start': '2026-01-01', 'end': '2026-03-31', 'val': 1, 'form': '10-Q', 'filed': 'x'},
        {'end': '2026-05-01', 'val': 1, 'form': '8-K', 'filed': 'x'}]}}}}}
    assert ef.newest_period_end(cf) == '2026-03-31'                            # 8-K ignored
    ef.merge_facts(cf, ef.parse_instance(INSTANCE, '10-Q', '2026-11-05', 'ACC-1'))
    assert len(cf['facts']['us-gaap']['Revenues']['units']['USD']) == 3
    assert 'Assets' in cf['facts']['us-gaap'] and 'dei' in cf['facts']
    assert ef.newest_period_end(cf) == '2026-09-30'


def _submissions():
    return {'filings': {'recent': {
        'form': ['8-K', '10-Q', '10-Q', '10-Q', '10-K'],
        'reportDate': ['2026-11-20', '2026-09-30', '2026-06-30', '2026-03-31', '2025-12-31'],
        'filingDate': ['2026-11-21', '2026-11-05', '2026-08-04', '2026-05-05', '2026-02-26'],
        'accessionNumber': ['A-0', 'A-3', 'A-2', 'A-1', 'A-K'],
        'isXBRL': [0, 1, 1, 1, 1]}}}


def test_missing_filings():
    rows = ef.missing_filings(_submissions(), '2026-03-31')
    assert [r['accn'] for r in rows] == ['A-2', 'A-3']                         # oldest first
    assert ef.missing_filings(_submissions(), '2026-09-30') == []
    assert len(ef.missing_filings(_submissions(), None)) == 4                  # no data: all


@pytest.mark.parametrize('names, expected', [
    (['duk-20260930.htm', 'duk-20260930_htm.xml', 'duk-20260930_cal.xml'], 'duk-20260930_htm.xml'),
    (['x.xsd', 'x_lab.xml', 'x_pre.xml', 'FilingSummary.xml', 'x-20260930.xml'], 'x-20260930.xml'),
    (['a.htm', 'b.htm'], None),
])
def test_instance_name(names, expected):
    assert ef.instance_name({'directory': {'item': [{'name': n} for n in names]}}) == expected


# --------------------------------------------------------------- end to end
class _Resp:
    def __init__(self, payload=None, content=b''):
        self._payload, self.content = payload, content

    def json(self):
        return self._payload


def _fake_sec(urls):
    def get(url):
        urls.append(url)
        if 'submissions' in url:
            return _Resp(_submissions())
        if url.endswith('index.json'):
            return _Resp({'directory': {'item': [{'name': 'duk-20260930_htm.xml'}]}})
        if url.endswith('_htm.xml'):
            if '/A2/' in url:
                return _Resp(content=INSTANCE.replace(b'2026-07-01', b'2026-04-01')
                             .replace(b'2026-09-30', b'2026-06-30')
                             .replace(b'9101000000', b'7428000000'))
            return _Resp(content=INSTANCE)
        raise AssertionError(url)
    return get


def _company_facts():
    s = '2026-01-01'
    return {'facts': {'us-gaap': {
        'Revenues': {'units': {'USD': [
            {'start': s, 'end': '2026-03-31', 'val': 8995000000, 'form': '10-Q', 'filed': '2026-05-05'},
            {'start': '2025-01-01', 'end': '2025-12-31', 'val': 30000000000, 'form': '10-K',
             'filed': '2026-02-26'}]}},
        'NetCashProvidedByUsedInOperatingActivities': {'units': {'USD': [
            {'start': s, 'end': '2026-03-31', 'val': 1512000000, 'form': '10-Q', 'filed': '2026-05-05'}]}},
    }}}


def test_get_fundamentals_fills_from_filings(monkeypatch):
    f = EdgarFundamentalsFetcher(db_config=None, user_agent='t t@example.com')
    urls = []
    monkeypatch.setattr(f, 'resolve_ticker',
                        lambda t: {'cik': 1326160, 'cik_padded': '0001326160', 'name': 'Duke'})
    monkeypatch.setattr(f, '_fetch_company_facts', lambda cik: _company_facts())
    monkeypatch.setattr(f, '_throttled_get', _fake_sec(urls))

    without = f.get_fundamentals('DUK', save_to_db=False)          # suite default: off
    assert not any('submissions' in u for u in urls)
    assert {r['period_end'] for r in without} == {'2026-03-31', '2025-12-31'}

    recs = f.get_fundamentals('DUK', save_to_db=False, fill_from_filings=True)
    got = {(r['period_end'], r['period_type']): r for r in recs}
    assert got[('2026-09-30', 'Q3')]['revenue'] == 9101000000
    assert got[('2026-06-30', 'Q2')]['revenue'] == 7428000000
    assert got[('2026-09-30', 'Q3')]['total_assets'] == 203863000000
    assert [u['accn'] for u in f.last_filings_used] == ['A-2', 'A-3']
    assert any(u.endswith('/1326160/A2/index.json') for u in urls)


def test_fill_survives_sec_errors(monkeypatch):
    f = EdgarFundamentalsFetcher(db_config=None, user_agent='t t@example.com')

    def broken(url):
        if 'submissions' in url:
            return _Resp(_submissions())
        raise ConnectionError('boom')
    monkeypatch.setattr(f, '_throttled_get', broken)
    cf = _company_facts()
    assert ef.fill_from_filings(f, 1, '0000000001', cf) == []
    assert ef.newest_period_end(cf) == '2026-03-31'                            # untouched
