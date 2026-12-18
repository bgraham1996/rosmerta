"""EDGAR quarter labels and YTD de-cumulation (fundamentals-quality design D2/D3).

Network- and DB-free, on synthetic companyfacts. Covers:
- D3: 52/53-week calendars end periods in the first days of a month. Labels are
  worked out from the end date snapped to the previous month's end, so JNJ's
  2021-04-04 quarter is Q1 (not Q2) and its 2021-01-03 year is fiscal 2020.
- D2: 10-Qs report cash flow year-to-date. Q2 = H1 − Q1 and Q3 = 9M − H1
  within one start date; reported quarters win; EPS is never de-cumulated; Q4
  then derives as FY − (Q1 + Q2 + Q3) = FY − 9M.
"""
from datetime import date

import pytest

from price_retrival import edgar_api
from price_retrival.edgar_api import EdgarFundamentalsFetcher, snap_month_end


@pytest.fixture
def fetcher():
    return EdgarFundamentalsFetcher(db_config=None, user_agent="test test@example.com")


def _fact(start, end, val, form="10-Q", filed="2026-01-01"):
    return {"start": start, "end": end, "val": val, "form": form, "filed": filed}


# --- D3: snapping and labels -------------------------------------------------


@pytest.mark.parametrize("d, snapped", [
    (date(2021, 4, 4), date(2021, 3, 31)),
    (date(2021, 1, 3), date(2020, 12, 31)),
    (date(2022, 7, 1), date(2022, 6, 30)),
    (date(2024, 3, 10), date(2024, 2, 29)),
    (date(2022, 9, 30), date(2022, 9, 30)),
    (date(2023, 1, 29), date(2023, 1, 29)),
    (date(2022, 3, 11), date(2022, 3, 11)),
])
def test_snap_month_end(d, snapped):
    assert snap_month_end(d) == snapped


@pytest.mark.parametrize("end, ptype, fy_end, expected", [
    # JNJ: 52/53-week, FY ends around 1 January
    ("2021-04-04", "QR", 12, ("Q1", 2021)),
    ("2021-07-04", "QR", 12, ("Q2", 2021)),
    ("2021-10-03", "QR", 12, ("Q3", 2021)),
    ("2021-01-03", "FY", 12, ("FY", 2020)),
    ("2022-01-02", "FY", 12, ("FY", 2021)),
    # KO 2022: the 07-01 and 09-30 quarters were both Q3
    ("2022-04-01", "QR", 12, ("Q1", 2022)),
    ("2022-07-01", "QR", 12, ("Q2", 2022)),
    ("2022-09-30", "QR", 12, ("Q3", 2022)),
    # NVDA: FY ends late January; FY2023 had two Q2s
    ("2022-05-01", "QR", 1, ("Q1", 2023)),
    ("2022-07-31", "QR", 1, ("Q2", 2023)),
    ("2022-10-30", "QR", 1, ("Q3", 2023)),
    ("2023-01-29", "FY", 1, ("FY", 2023)),
    # Ordinary calendars unchanged
    ("2022-06-30", "QR", 12, ("Q2", 2022)),
    ("2024-12-28", "QR", 9, ("Q1", 2025)),     # AAPL-style
])
def test_fiscal_quarter_labels(fetcher, end, ptype, fy_end, expected):
    assert fetcher._determine_fiscal_quarter(end, ptype, fy_end) == expected


def test_fy_end_month_snaps(fetcher):
    jnj = {("2021-01-03", "FY"), ("2022-01-02", "FY"), ("2023-01-01", "FY")}
    assert fetcher._detect_fy_end_month(jnj) == 12
    nvda = {("2023-01-29", "FY"), ("2024-01-28", "FY"), ("2025-02-02", "FY")}
    assert fetcher._detect_fy_end_month(nvda) == 1


# --- D2: de-cumulation -------------------------------------------------------


def test_q2_q3_from_ytd(fetcher):
    facts = [
        _fact("2022-01-01", "2022-03-31", 10),          # Q1
        _fact("2022-01-01", "2022-06-30", 25),          # H1
        _fact("2022-01-01", "2022-09-30", 45),          # 9M
        _fact("2022-01-01", "2022-12-31", 70, "10-K"),  # FY
    ]
    out = fetcher._deduplicate_facts(facts, False, None, None, decumulate=True)
    assert out == {("2022-03-31", "QR"): 10, ("2022-06-30", "QR"): 15,
                   ("2022-09-30", "QR"): 20, ("2022-12-31", "FY"): 70}


def test_without_decumulate_ytd_is_still_dropped(fetcher):
    facts = [_fact("2022-01-01", "2022-03-31", 10), _fact("2022-01-01", "2022-06-30", 25)]
    out = fetcher._deduplicate_facts(facts, False, None, None)
    assert out == {("2022-03-31", "QR"): 10}


def test_reported_quarter_wins_over_derived(fetcher):
    facts = [
        _fact("2022-01-01", "2022-03-31", 10),
        _fact("2022-04-01", "2022-06-30", 16),          # reported Q2
        _fact("2022-01-01", "2022-06-30", 25),          # H1 would give 15
    ]
    out = fetcher._deduplicate_facts(facts, False, None, None, decumulate=True)
    assert out[("2022-06-30", "QR")] == 16


def test_different_starts_are_not_subtracted(fetcher):
    facts = [
        _fact("2021-01-01", "2021-09-30", 40),          # last year's 9M
        _fact("2022-01-01", "2022-06-30", 25),          # this year's H1 only
    ]
    assert fetcher._deduplicate_facts(facts, False, None, None, decumulate=True) == {}


def test_q3_from_h1_and_9m_without_q1(fetcher):
    facts = [_fact("2022-01-01", "2022-06-30", 25), _fact("2022-01-01", "2022-09-30", 45)]
    out = fetcher._deduplicate_facts(facts, False, None, None, decumulate=True)
    assert out == {("2022-09-30", "QR"): 20}


def test_latest_filing_wins_for_ytd(fetcher):
    facts = [
        _fact("2022-01-01", "2022-03-31", 10),
        _fact("2022-01-01", "2022-06-30", 25, filed="2022-08-01"),
        _fact("2022-01-01", "2022-06-30", 27, filed="2023-08-01"),   # restated
    ]
    out = fetcher._deduplicate_facts(facts, False, None, None, decumulate=True)
    assert out[("2022-06-30", "QR")] == 17


def test_windowed_fetch_keeps_q1_for_the_chain(fetcher):
    facts = [_fact("2020-09-27", "2020-12-26", 10),     # Q1, before the window
             _fact("2020-09-27", "2021-03-27", 25)]     # H1, inside it
    out = fetcher._deduplicate_facts(facts, False, date(2021, 1, 1), None, decumulate=True)
    assert out == {("2021-03-27", "QR"): 15}


def test_pep_style_12_12_12_16_weeks(fetcher):
    s = "2021-12-26"
    facts = [
        _fact(s, "2022-03-19", 12),                     # 12 weeks
        _fact(s, "2022-06-11", 30),                     # 24 weeks
        _fact(s, "2022-09-03", 50),                     # 36 weeks
        _fact(s, "2022-12-31", 80, "10-K"),
    ]
    out = fetcher._deduplicate_facts(facts, False, None, None, decumulate=True)
    assert out[("2022-06-11", "QR")] == 18
    assert out[("2022-09-03", "QR")] == 20


def test_17_week_quarter_is_a_quarter(fetcher):
    facts = [_fact("2022-09-04", "2022-12-31", 30)]     # 118 days
    out = fetcher._deduplicate_facts(facts, False, None, None)
    assert out == {("2022-12-31", "QR"): 30}


def test_eps_is_not_decumulated(fetcher, monkeypatch):
    facts_json = {"facts": {"us-gaap": {"EPS": {"units": {"USD/shares": [
        _fact("2022-01-01", "2022-03-31", 1.0),
        _fact("2022-01-01", "2022-06-30", 2.5),
    ]}}, "OCF": {"units": {"USD": [
        _fact("2022-01-01", "2022-03-31", 10),
        _fact("2022-01-01", "2022-06-30", 25),
    ]}}}}}
    monkeypatch.setattr(edgar_api, "XBRL_TAG_MAP",
                        {"eps_basic": ["EPS"], "operating_cash_flow": ["OCF"]})
    eps = fetcher._extract_facts(facts_json, "eps_basic", None, None)
    ocf = fetcher._extract_facts(facts_json, "operating_cash_flow", None, None)
    assert eps == {("2022-03-31", "QR"): 1.0}
    assert ocf == {("2022-03-31", "QR"): 10, ("2022-06-30", "QR"): 15}


# --- End to end through get_fundamentals ------------------------------------


def _run(fetcher, monkeypatch, tags, tag_map):
    facts_json = {"facts": {"us-gaap": {t: {"units": {"USD": f}} for t, f in tags.items()}}}
    monkeypatch.setattr(edgar_api, "XBRL_TAG_MAP", tag_map)
    monkeypatch.setattr(fetcher, "resolve_ticker",
                        lambda t: {"cik": 1, "cik_padded": "0000000001", "name": "Shape Co"})
    monkeypatch.setattr(fetcher, "_fetch_company_facts", lambda cik: facts_json)
    return fetcher.get_fundamentals("SHAPE", save_to_db=False)


def test_jnj_shaped_year_end_to_end(fetcher, monkeypatch):
    """52-week fiscal 2021 (2021-01-04 → 2022-01-02): revenue reported per
    quarter, cash flow only year-to-date."""
    s = "2021-01-04"
    rev = [_fact(s, "2021-04-04", 100), _fact("2021-04-05", "2021-07-04", 110),
           _fact("2021-07-05", "2021-10-03", 120), _fact(s, "2022-01-02", 460, "10-K")]
    ocf = [_fact(s, "2021-04-04", 20), _fact(s, "2021-07-04", 45),
           _fact(s, "2021-10-03", 75), _fact(s, "2022-01-02", 110, "10-K")]
    recs = _run(fetcher, monkeypatch, {"Revenues": rev, "OCF": ocf},
                {"revenue": ["Revenues"], "operating_cash_flow": ["OCF"]})
    got = {(r["period_type"], r["fiscal_year"]): r for r in recs}
    assert set(got) == {("Q1", 2021), ("Q2", 2021), ("Q3", 2021), ("Q4", 2021), ("FY", 2021)}
    assert got[("Q1", 2021)]["period_end"] == "2021-04-04"     # stored date unchanged
    assert [got[(q, 2021)]["operating_cash_flow"] for q in ("Q1", "Q2", "Q3", "Q4")] == \
        [20, 25, 30, 35]                                        # Q4 = FY − 9M
    assert got[("Q4", 2021)]["revenue"] == 460 - 330
    assert got[("Q4", 2021)]["period_end"] == "2022-01-02"


def test_ko_shaped_year_has_one_of_each_label(fetcher, monkeypatch):
    s = "2022-01-01"
    rev = [_fact(s, "2022-04-01", 100), _fact("2022-04-02", "2022-07-01", 110),
           _fact("2022-07-02", "2022-09-30", 120), _fact(s, "2022-12-31", 450, "10-K")]
    recs = _run(fetcher, monkeypatch, {"Revenues": rev}, {"revenue": ["Revenues"]})
    labels = sorted((r["fiscal_year"], r["period_type"]) for r in recs)
    assert labels == [(2022, "FY"), (2022, "Q1"), (2022, "Q2"), (2022, "Q3"), (2022, "Q4")]
