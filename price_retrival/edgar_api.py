"""
EDGAR Fundamentals Fetcher — SEC XBRL API with PostgreSQL Integration
=====================================================================
Fetches fundamental financial data from SEC EDGAR's free XBRL API
and stores it in the PostgreSQL database.

Mirrors the connection and DB patterns from IB_stocks.py so that
both fetchers share the same db_config dict from main.py.

SEC EDGAR API:
  - No API key required
  - Requires User-Agent header with name + email
  - Rate limit: 10 requests/second
  - Data source: XBRL companyfacts endpoint
"""

import os
import json
import time
import logging
import requests
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime, date, timedelta
from pathlib import Path
from dotenv import load_dotenv

from price_retrival.edgar_basis import is_unmatched, one_basis, unmatched_years

load_dotenv()
email = os.getenv('email')


# =============================================================
# XBRL Tag → DB Column Mapping
# =============================================================
# SEC EDGAR uses US-GAAP XBRL taxonomy tags. Companies may use
# different tags for the same concept (e.g. Revenue has several
# variants). We try each tag in order and take the first match.

XBRL_TAG_MAP = {
    # --- Income Statement ---
    'revenue': [
        # Brokers and banks report "net revenues" here; for them the
        # contract-revenue tag below is only fees/commissions (IBKR: 2.44 bn of
        # 6.21 bn in FY2025) and MS tags nothing else (financials-coverage D3).
        'RevenuesNetOfInterestExpense',
        'RevenueFromContractWithCustomerExcludingAssessedTax',
        'RevenueFromContractWithCustomerIncludingAssessedTax',
        'Revenues',
        'SalesRevenueNet',
        'SalesRevenueGoodsNet',
        'SalesRevenueServicesNet',
    ],
    'cost_of_revenue': [
        'CostOfGoodsAndServicesSold',
        'CostOfGoodsSold',
        'CostOfRevenue',
        'CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization',
    ],
    'gross_profit': [
        'GrossProfit',
    ],
    'operating_expenses': [
        'OperatingExpenses',
        'CostsAndExpenses',
    ],
    'operating_income': [
        'OperatingIncomeLoss',
    ],
    'net_income': [
        'NetIncomeLoss',
        'NetIncomeLossAvailableToCommonStockholdersBasic',
        'ProfitLoss',
    ],
    'eps_basic': [
        'EarningsPerShareBasic',
    ],
    'eps_diluted': [
        'EarningsPerShareDiluted',
    ],
    'research_and_development': [
        'ResearchAndDevelopmentExpense',
        'ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost',
    ],
    'sga_expense': [
        'SellingGeneralAndAdministrativeExpense',
        'GeneralAndAdministrativeExpense',
    ],

    # --- Balance Sheet ---
    'total_assets': [
        'Assets',
    ],
    'total_liabilities': [
        'Liabilities',
        # Filers without `Liabilities` (KO, AMZN, …) are derived from
        # COMPONENT_TAGS in derive_fields (financials-coverage D2).
    ],
    'total_equity': [
        'StockholdersEquity',
        'StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest',
    ],
    'cash_and_equivalents': [
        'CashAndCashEquivalentsAtCarryingValue',
        'CashCashEquivalentsAndShortTermInvestments',
        'Cash',
    ],
    'total_debt': [
        'LongTermDebt',
        'LongTermDebtAndCapitalLeaseObligations',
        'LongTermDebtNoncurrent',
    ],

    # --- Cash Flow ---
    'operating_cash_flow': [
        'NetCashProvidedByUsedInOperatingActivities',
        'NetCashProvidedByUsedInOperatingActivitiesContinuingOperations',
    ],
    'capex': [
        'PaymentsToAcquirePropertyPlantAndEquipment',
        'PaymentsToAcquireProductiveAssets',
    ],
    'free_cash_flow': [
        # Rarely reported directly; we compute it if missing
    ],

    # --- Shares ---
    'shares_outstanding': [
        'CommonStockSharesOutstanding',
        'EntityCommonStockSharesOutstanding',
        'WeightedAverageNumberOfShareOutstandingBasicAndDiluted',
        'WeightedAverageNumberOfDilutedSharesOutstanding',
    ],

    # --- Financial Sector: Banks & Investment Banks ---
    # Net interest income: interest earned minus interest paid.
    # Primary revenue driver for commercial banks (JPM, BAC, WFC).
    'net_interest_income': [
        'InterestIncomeExpenseNet',       # JPM/GS: 170+ facts
        'InterestRevenueExpense',         # older tag variant
    ],
    # Non-interest income: fees, trading, advisory, commissions.
    # Second major revenue component for banks.
    'noninterest_income': [
        'NoninterestIncome',              # JPM/GS: 166+ facts
    ],
    # Non-interest expense: compensation, occupancy, tech, etc.
    # Primary expense line for banks (replaces operating_expenses).
    'noninterest_expense': [
        'NoninterestExpense',             # JPM/GS: 224+ facts
    ],
    # Provision for credit losses: expected loan losses.
    # Key risk indicator for banks.
    'provision_for_credit_losses': [
        'ProvisionForLoanLeaseAndOtherLosses',    # GS: 94 facts
        'ProvisionForLoanAndLeaseLosses',          # GS older: 58 facts
        'ProvisionForLoanLossesExpensed',           # BRK: 53 facts
        'ProvisionForCreditLosses',                 # alternate tag
    ],

    # --- Financial Sector: Insurance ---
    # Premiums earned: core revenue for insurers (BRK insurance ops).
    'premiums_earned': [
        'PremiumsEarnedNet',
        'PremiumsEarnedNetPropertyAndCasualty',   # BRK: 9 facts (deprecated but used)
    ],

    # --- Financial Sector: General ---
    # Investment income: income from investment portfolios.
    # Relevant for insurers, asset managers, and banks.
    'investment_income': [
        'InvestmentIncomeInterestAndDividend',    # BLK: 199 facts
        'InvestmentIncomeInterest',               # GS: 33 facts
        'NetInvestmentIncome',
        'GainLossOnInvestments',                  # BRK: 201 facts
    ],
}

# Concepts fetched only as inputs to derived columns (``derive_fields``);
# they aren't stored. Design: project/design/financials-coverage.md.
COMPONENT_TAGS = {
    # D2: liabilities = (liabilities + equity) - total equity incl. NCI
    'liabilities_and_equity': ['LiabilitiesAndStockholdersEquity'],
    'equity_incl_nci': ['StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest'],
    # D4 (b): total borrowings, leases excluded
    'debt_combined': ['DebtLongtermAndShorttermCombinedAmount'],
    'ltd_incl_current': ['LongTermDebt',
                         'LongTermDebtAndCapitalLeaseObligationsIncludingCurrentMaturities'],
    'ltd_noncurrent': ['LongTermDebtNoncurrent', 'LongTermDebtAndCapitalLeaseObligations'],
    'ltd_current': ['LongTermDebtCurrent', 'LongTermDebtAndCapitalLeaseObligationsCurrent'],
    'debt_current': ['DebtCurrent'],  # current LTD + short-term borrowings
    'short_term_borrowings': ['ShortTermBorrowings'],
    'commercial_paper': ['CommercialPaper'],
    # D5: gross profit only from a cost line that includes D&A. The largest
    # wins (LARGEST_WINS): CAT tags a small sub-item CostOfGoodsAndServicesSold
    # beside its CostOfRevenue total.
    'cost_of_revenue_incl_da': ['CostOfGoodsAndServicesSold', 'CostOfGoodsSold',
                                'CostOfRevenue'],
}
#: Components where the largest tagged value for a period is used, not the first.
LARGEST_WINS = {'cost_of_revenue_incl_da'}
COMPONENT_INSTANT = {
    'liabilities_and_equity', 'equity_incl_nci', 'debt_combined', 'ltd_incl_current',
    'ltd_noncurrent', 'ltd_current', 'debt_current', 'short_term_borrowings',
    'commercial_paper',
}


def total_debt_from(c):
    """Total borrowings for one period from component values (D4 b).

    ``DebtLongtermAndShorttermCombinedAmount`` when tagged. Otherwise long-term
    debt including current maturities (``LongTermDebt``, or noncurrent +
    current portion), plus short-term borrowings, or commercial paper when
    no short-term borrowings are tagged (they often include it). A
    ``DebtCurrent`` total replaces the current portion and short-term lines.
    Leases are excluded. None when nothing is tagged.
    """
    def g(k):
        return c.get(k)

    if g('debt_combined') is not None:
        return g('debt_combined')
    noncurrent = g('ltd_noncurrent')
    if g('debt_current') is not None and (noncurrent is not None
                                          or g('ltd_incl_current') is None):
        return (noncurrent or 0) + g('debt_current')
    long_total = g('ltd_incl_current')
    if long_total is None and (noncurrent is not None or g('ltd_current') is not None):
        long_total = (noncurrent or 0) + (g('ltd_current') or 0)
    short = g('short_term_borrowings')
    if short is None:
        short = g('commercial_paper')
    if long_total is None and short is None:
        return None
    return (long_total or 0) + (short or 0)


def derive_fields(record, components):
    """Fill derived columns in place for one period (financials-coverage D2, D4, D5).

    - ``total_liabilities``: ``Liabilities`` when tagged, else liabilities and
      equity minus total equity (incl. NCI when tagged).
    - ``total_debt``: ``total_debt_from`` the components, when any is tagged
      (it replaces the single-tag value).
    - ``gross_profit``: revenue minus a cost line that includes D&A, when
      ``GrossProfit`` isn't tagged.
    """
    if record.get('total_liabilities') is None:
        le = components.get('liabilities_and_equity')
        eq = components.get('equity_incl_nci')
        if eq is None:
            eq = record.get('total_equity')
        if le is not None and eq is not None:
            record['total_liabilities'] = le - eq
    debt = total_debt_from(components)
    if debt is not None:
        record['total_debt'] = debt
    if record.get('gross_profit') is None:
        rev, cost = record.get('revenue'), components.get('cost_of_revenue_incl_da')
        if rev is not None and cost is not None:
            record['gross_profit'] = rev - cost
    return record


#: A tagged GrossProfit this far (share of revenue) from revenue - cost means
#: the two describe different things.
GROSS_PROFIT_TOLERANCE = 0.10


def settle_gross_profit(records):
    """Make gross profit consistent within each fiscal year, in place
    (financials-coverage D10).

    Reads the private ``_cost`` (cost line incl. D&A) and ``_gp_tagged`` keys.
    Where a filer tags GrossProfit in some periods of a year and the cost line
    in others, the two can disagree:

    - in most periods that have both: the cost line isn't its whole cost (CRL
      tags products only), so nothing is derived from it that year;
    - in the odd one: that tagged figure is the outlier (HON Q3 2025, where
      revenue was restated and GrossProfit wasn't), so revenue - cost replaces it.
    """
    years = {}
    for r in records:
        years.setdefault(r['fiscal_year'], []).append(r)
    for rows in years.values():
        both = [r for r in rows if r.get('_gp_tagged') and r.get('_cost') is not None
                and (r.get('revenue') or 0) > 0]
        off = [r for r in both if abs(r['gross_profit'] - (r['revenue'] - r['_cost']))
               > GROSS_PROFIT_TOLERANCE * r['revenue']]
        if not off:
            continue
        if 2 * len(off) > len(both):
            for r in rows:
                if not r.get('_gp_tagged'):
                    r['gross_profit'] = r['_cost'] = None
        else:
            for r in off:
                r['gross_profit'], r['_gp_tagged'] = r['revenue'] - r['_cost'], False


def drop_impossible_gross_profit(record):
    """Empty a gross profit above positive revenue, in place: some input is
    wrong and there's no telling which. A negative one is legitimate."""
    rev, gp = record.get('revenue'), record.get('gross_profit')
    if rev is not None and gp is not None and rev > 0 and gp > rev:
        record['gross_profit'] = None


#: Concepts worth knowing about when a column comes back empty: not mapped, but
#: often the reason ("this filer tags X instead"). Shown by
#: ``rosmerta check edgar-tags`` (financials-coverage D7). Keys without a stored
#: column (interest_expense, depreciation) are inputs for later metrics.
CANDIDATE_TAGS = {
    'revenue': ['InterestAndDividendIncomeOperating', 'NoninterestIncome',
                'RegulatedAndUnregulatedOperatingRevenue', 'ElectricUtilityRevenue',
                'RealEstateRevenueNet', 'OperatingLeasesIncomeStatementLeaseRevenue',
                'RevenueFromContractWithCustomerProductAndServiceExcludingAssessedTax'],
    'operating_income': [
        'IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest',
        'IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments'],
    'total_debt': ['OperatingLeaseLiability', 'FinanceLeaseLiability', 'SecuredDebt',
                   'UnsecuredDebt', 'OtherLongTermDebt', 'NotesPayable', 'LongTermDebtFairValue'],
    'cash_and_equivalents': ['CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents',
                             'ShortTermInvestments', 'MarketableSecuritiesCurrent'],
    'capex': ['PaymentsToAcquireOtherPropertyPlantAndEquipment', 'PaymentsForCapitalImprovements',
              'PaymentsToAcquireRealEstate'],
    'shares_outstanding': ['WeightedAverageNumberOfSharesOutstandingBasic'],
    'interest_expense': ['InterestExpense', 'InterestExpenseNonoperating', 'InterestExpenseDebt'],
    'depreciation': ['DepreciationDepletionAndAmortization', 'DepreciationAndAmortization',
                     'DepreciationAmortizationAndAccretionNet'],
}

TAG_COVERAGE_COLUMNS = ['column', 'tag', 'role', 'facts', 'first', 'last']


def tag_coverage(company_facts, column=None):
    """Which concepts a company tags for each column (``TAG_COVERAGE_COLUMNS``).

    ``role`` is ``mapped`` (in ``XBRL_TAG_MAP``, first match per period wins,
    in list order), ``component`` (an input to a derived column, see
    ``COMPONENT_TAGS``) or ``candidate`` (``CANDIDATE_TAGS``: present but not
    used). Only 10-K/10-Q facts count. Concepts the company doesn't tag are
    left out, except mapped ones, which are listed with 0 facts so an empty
    column shows what was tried. Pure; no network.
    """
    facts = company_facts.get('facts', {})
    forms = {'10-K', '10-K/A', '10-Q', '10-Q/A'}

    def stats(tag):
        vals = []
        for tax in ('us-gaap', 'dei'):
            for unit in facts.get(tax, {}).get(tag, {}).get('units', {}).values():
                vals.extend(v for v in unit if v.get('form') in forms and v.get('end'))
        if not vals:
            return 0, None, None
        ends = sorted(v['end'] for v in vals)
        return len(vals), ends[0], ends[-1]

    derived_inputs = {
        'total_liabilities': ['liabilities_and_equity', 'equity_incl_nci'],
        'total_debt': ['debt_combined', 'ltd_incl_current', 'ltd_noncurrent', 'ltd_current',
                       'debt_current', 'short_term_borrowings', 'commercial_paper'],
        'gross_profit': ['cost_of_revenue_incl_da'],
    }
    rows = []
    columns = list(dict.fromkeys(list(XBRL_TAG_MAP) + list(CANDIDATE_TAGS)))
    for col in columns:
        if column and col != column:
            continue
        for tag in XBRL_TAG_MAP.get(col, []):
            rows.append((col, tag, 'mapped', *stats(tag)))
        listed = set(XBRL_TAG_MAP.get(col, []))
        for name in derived_inputs.get(col, []):
            for tag in COMPONENT_TAGS[name]:
                n, first, last = stats(tag)
                if n and tag not in listed:
                    rows.append((col, tag, 'component', n, first, last))
                    listed.add(tag)
        for tag in CANDIDATE_TAGS.get(col, []):
            n, first, last = stats(tag)
            if n:
                rows.append((col, tag, 'candidate', n, first, last))
    return rows


# Tags that represent balance sheet (point-in-time / "instant") values
# vs income statement / cash flow (duration) values.
#: A derived Q4 below zero in these is a mismatch, not a figure.
NEVER_NEGATIVE = ('cost_of_revenue', 'research_and_development', 'sga_expense', 'capex')

#: Flows a spin-off leaves alone in total: keep the latest version when the
#: chosen basis has none.
BASIS_FREE = ('net_income', 'operating_cash_flow', 'capex', 'free_cash_flow')

INSTANT_TAGS = {
    'total_assets', 'total_liabilities', 'total_equity',
    'cash_and_equivalents', 'total_debt', 'shares_outstanding',
}

# Duration fields whose single quarters are never derived from year-to-date
# differences (per-share values don't subtract cleanly).
NO_DECUMULATE = {'eps_basic', 'eps_diluted'}

# A period ending in the first SNAP_DAYS days of a month is labelled as if it
# ended on the last day of the previous month (52/53-week fiscal calendars:
# JNJ's 2021-04-04 quarter is Q1, its 2021-01-03 year is fiscal 2020).
SNAP_DAYS = 10

# Single-quarter steps between cumulative facts: 12- to 16-week quarters
# (PEP/COST run 12/12/12/16 weeks) plus slack.
QUARTER_STEP_DAYS = (60, 125)


def snap_month_end(d):
    """``d`` moved to the previous month's last day when it falls in the first
    ``SNAP_DAYS`` days of a month; otherwise ``d``. Labelling only: stored
    ``period_end`` keeps the real date."""
    if d.day <= SNAP_DAYS:
        return d.replace(day=1) - timedelta(days=1)
    return d


class EdgarFundamentalsFetcher:
    """
    Fetches fundamental financial data from SEC EDGAR's XBRL API
    and stores it in PostgreSQL.

    Uses the same db_config pattern as IBStockDataFetcher so both
    can share configuration from a single main.py.
    """

    # SEC requires max 10 req/sec; we'll be conservative
    REQUEST_DELAY = 0.15  # seconds between requests

    # Cache directory for CIK mapping file
    CACHE_DIR = Path.home() / '.stock_cli' / 'cache'

    def __init__(self, db_config=None, user_agent=email):
        """
        Args:
            db_config:   Dict with PostgreSQL connection params, e.g.:
                         {'host': 'localhost', 'port': 5432,
                          'dbname': 'stocks', 'user': 'stock_user',
                          'password': '...'}
                         If None, database features are disabled.
            user_agent:  SEC-required User-Agent string.
                         If None, reads from EDGAR_USER_AGENT env var.
                         Format: "Name email@example.com"
        """
        self.db_config = db_config
        self.db_conn = None

        # SEC User-Agent
        self.user_agent = user_agent or os.environ.get('EDGAR_USER_AGENT')
        if not self.user_agent:
            raise ValueError(
                "SEC EDGAR requires a User-Agent header. "
                "Set EDGAR_USER_AGENT env var or pass user_agent= "
                "Format: 'Your Name your@email.com'"
            )

        # HTTP session with rate limiting
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': self.user_agent,
            'Accept-Encoding': 'gzip, deflate',
        })
        self._last_request_time = 0

        # CIK mapping cache
        self._ticker_to_cik = None

        # Outcome of the most recent get_fundamentals() DB save:
        # None = no save attempted, True = stored, False = save failed/rolled
        # back. get_fundamentals returns the records either way, so callers
        # (bulk fetch, CLI) must check this before reporting success.
        self.last_save_ok = None

        self.logger = logging.getLogger(__name__)

    # ---------------------------------------------------------
    # Rate-limited request
    # ---------------------------------------------------------
    def _throttled_get(self, url):
        """
        GET request with rate limiting to respect SEC's 10 req/sec limit.
        """
        elapsed = time.time() - self._last_request_time
        if elapsed < self.REQUEST_DELAY:
            time.sleep(self.REQUEST_DELAY - elapsed)

        self.logger.debug(f"GET {url}")
        response = self.session.get(url)
        self._last_request_time = time.time()

        response.raise_for_status()
        return response

    # ---------------------------------------------------------
    # Database Connection (matches IB_stocks.py pattern)
    # ---------------------------------------------------------
    def connect_db(self):
        """Establish PostgreSQL connection. Returns True on success."""
        if not self.db_config:
            self.logger.warning("No db_config provided — database features disabled")
            return False
        try:
            self.db_conn = psycopg2.connect(**self.db_config)
            self.db_conn.autocommit = False
            self.logger.info("Connected to PostgreSQL")
            return True
        except Exception as e:
            self.logger.error(f"Failed to connect to PostgreSQL: {e}")
            return False

    def disconnect(self):
        """Close DB connection and HTTP session."""
        try:
            if self.db_conn and not self.db_conn.closed:
                self.db_conn.close()
                self.logger.info("Closed DB connection")
        except Exception as e:
            self.logger.error(f"Error closing DB connection: {e}")

        try:
            self.session.close()
        except Exception:
            pass

    # ---------------------------------------------------------
    # Context Manager (matches IB_stocks.py pattern)
    # ---------------------------------------------------------
    def __enter__(self):
        if self.db_config:
            self.connect_db()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.disconnect()

    def __del__(self):
        try:
            self.disconnect()
        except Exception:
            pass

    # ---------------------------------------------------------
    # Ticker → CIK Resolution
    # ---------------------------------------------------------
    def _load_ticker_map(self, force_refresh=False):
        """
        Load the SEC ticker→CIK mapping from cache or download it.
        The file at sec.gov/files/company_tickers.json is small (~1MB)
        and changes infrequently.
        """
        if self._ticker_to_cik and not force_refresh:
            return

        self.CACHE_DIR.mkdir(parents=True, exist_ok=True)
        cache_file = self.CACHE_DIR / 'company_tickers.json'

        # Use cache if less than 24 hours old
        if (cache_file.exists() and not force_refresh
                and (time.time() - cache_file.stat().st_mtime) < 86400):
            with open(cache_file, 'r') as f:
                data = json.load(f)
        else:
            self.logger.info("Downloading SEC company tickers mapping...")
            resp = self._throttled_get(
                'https://www.sec.gov/files/company_tickers.json'
            )
            data = resp.json()
            with open(cache_file, 'w') as f:
                json.dump(data, f)
            self.logger.info(f"Cached {len(data)} company records")

        # Build lookup: ticker (upper) -> {cik, name}
        self._ticker_to_cik = {}
        for entry in data.values():
            ticker = entry['ticker'].upper()
            self._ticker_to_cik[ticker] = {
                'cik': entry['cik_str'],
                'name': entry['title'],
            }

    def resolve_ticker(self, ticker):
        """
        Resolve a ticker symbol to CIK and company name.

        Returns:
            dict with 'cik' (int), 'cik_padded' (str, 10-digit),
            and 'name' (str). Or None if not found.
        """
        self._load_ticker_map()
        ticker = ticker.upper()
        info = self._ticker_to_cik.get(ticker)
        if not info:
            return None

        cik = int(info['cik'])
        return {
            'cik': cik,
            'cik_padded': str(cik).zfill(10),
            'name': info['name'],
        }

    # ---------------------------------------------------------
    # Stock lookup / auto-create (matches IB_stocks.py pattern)
    # ---------------------------------------------------------
    def _get_or_create_stock(self, symbol, company_name):
        """
        Look up a stock by symbol. If it doesn't exist,
        insert a minimal record with source='edgar'.
        Returns the stock_id.
        """
        if not self.db_conn or self.db_conn.closed:
            if not self.connect_db():
                return None

        with self.db_conn.cursor() as cur:
            # First try exact match on symbol (any exchange)
            cur.execute(
                "SELECT stock_id FROM stocks WHERE symbol = %s LIMIT 1",
                (symbol,)
            )
            row = cur.fetchone()
            if row:
                return row[0]

            # Auto-create with source='edgar' flag
            cur.execute(
                """INSERT INTO stocks (symbol, name, source)
                   VALUES (%s, %s, %s) RETURNING stock_id""",
                (symbol, company_name, 'edgar')
            )
            stock_id = cur.fetchone()[0]
            self.db_conn.commit()
            self.logger.info(
                f"Created stock record from EDGAR: {symbol} "
                f"({company_name}) -> id {stock_id}"
            )
            return stock_id

    # ---------------------------------------------------------
    # Fetch Log (matches IB_stocks.py pattern)
    # ---------------------------------------------------------
    def _log_fetch(self, stock_id, data_type, fetch_start, fetch_end,
                   records_fetched, status='success', error_message=None):
        """Record a fetch operation in the fetch_log table."""
        if not self.db_conn or self.db_conn.closed:
            return

        try:
            with self.db_conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO fetch_log
                       (stock_id, data_type, fetch_start, fetch_end,
                        bars_fetched, status, error_message)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                    (stock_id, data_type, fetch_start, fetch_end,
                     records_fetched, status, error_message)
                )
            self.db_conn.commit()
        except Exception as e:
            self.logger.error(f"Error logging fetch: {e}")
            self.db_conn.rollback()

    # ---------------------------------------------------------
    # Fetch Company Facts from EDGAR
    # ---------------------------------------------------------
    def _fetch_company_facts(self, cik_padded):
        """
        Fetch the full companyfacts JSON from SEC EDGAR.

        Returns the parsed JSON dict, or None on error.
        """
        url = f'https://data.sec.gov/api/xbrl/companyfacts/CIK{cik_padded}.json'
        try:
            resp = self._throttled_get(url)
            return resp.json()
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 404:
                self.logger.error(
                    f"No XBRL data found for CIK {cik_padded}. "
                    "Company may not have XBRL filings."
                )
            else:
                self.logger.error(f"HTTP error fetching company facts: {e}")
            return None
        except Exception as e:
            self.logger.error(f"Error fetching company facts: {e}")
            return None

    def latest_periodic_filing(self, ticker):
        """``(report_date, form, filing_date)`` of the newest 10-Q/10-K in the
        SEC submissions list, or None (financials-coverage D6 a). Network."""
        info = self.resolve_ticker(ticker)
        if not info:
            return None
        try:
            sub = self._throttled_get(
                f"https://data.sec.gov/submissions/CIK{info['cik_padded']}.json").json()
        except Exception as e:  # noqa: BLE001 - reported as no filing
            self.logger.warning(f"{ticker}: submissions lookup failed: {e}")
            return None
        recent = sub.get('filings', {}).get('recent', {})
        for form, report, filed in zip(recent.get('form', []), recent.get('reportDate', []),
                                       recent.get('filingDate', [])):
            if form in ('10-Q', '10-K', '10-Q/A', '10-K/A') and report:
                return report, form, filed
        return None

    # ---------------------------------------------------------
    # Extract & Deduplicate Facts
    # ---------------------------------------------------------
    def _extract_facts(self, company_facts, db_column, start_date, end_date,
                       tags=None, instant=None, largest=False):
        """
        For a given DB column, try each XBRL tag in priority order.
        Extract facts, deduplicate, and filter by date range.

        With ``largest``, a period tagged under several concepts takes the
        largest value instead of the first tag's.

        Returns a dict: {(period_end, period_type): value}
        where period_end is a date string and period_type is
        'Q1','Q2','Q3','Q4', or 'FY'.
        """
        xbrl_tags = tags if tags is not None else XBRL_TAG_MAP.get(db_column, [])
        if not xbrl_tags:
            return {}

        is_instant = instant if instant is not None else db_column in INSTANT_TAGS
        # Per-share figures don't subtract cleanly (share counts move between
        # periods), so EPS quarters are never derived from YTD differences.
        decumulate = not is_instant and db_column not in NO_DECUMULATE

        # Try us-gaap first, then dei (for shares outstanding)
        taxonomies_to_try = ['us-gaap', 'dei']

        # Collect facts from ALL matching tags, not just the first one.
        # Companies sometimes switch XBRL tags mid-history (e.g. LLY
        # switched from ResearchAndDevelopmentExpense to
        # ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost
        # in Q3 2023). We merge data from all tags, with earlier tags
        # in the priority list winning when there's overlap for a period.
        merged_result = {}

        for taxonomy in taxonomies_to_try:
            tax_facts = company_facts.get('facts', {}).get(taxonomy, {})
            for tag in xbrl_tags:
                tag_data = tax_facts.get(tag, {})
                tag_facts = []
                for unit_key, unit_facts in tag_data.get('units', {}).items():
                    tag_facts.extend(unit_facts)

                if not tag_facts:
                    continue

                # Process this tag's facts through the standard pipeline
                tag_result = self._deduplicate_facts(
                    tag_facts, is_instant, start_date, end_date,
                    decumulate=decumulate,
                )

                # Merge: only add periods not already covered by a
                # higher-priority tag
                for key, value in tag_result.items():
                    if key not in merged_result or (largest and value > merged_result[key]):
                        merged_result[key] = value

        return merged_result

    def _deduplicate_facts(self, facts, is_instant, start_date, end_date,
                           decumulate=False):
        """
        Filter, classify, and deduplicate a list of XBRL facts.

        With ``decumulate``, year-to-date facts fill in single quarters that
        weren't reported on their own: 10-Qs report cash flow as 6- and
        9-month figures, so Q2 = H1 − Q1 and Q3 = 9M − H1. Only facts sharing
        a ``start`` (one fiscal year's cumulative chain) are subtracted, and a
        reported quarter always wins over a derived one. Q4 is left to
        ``_derive_q4_records`` (FY − Q1 − Q2 − Q3, which equals FY − 9M).

        A windowed fetch reads a year before ``start_date`` so the chain still
        has its Q1, then keeps only periods ending on or after ``start_date``.

        Returns a dict: {(period_end_str, period_type): value}
        """
        read_from = start_date
        if decumulate and start_date:
            read_from = start_date - timedelta(days=400)
        quarters, ytd = self._classify_facts(facts, is_instant, read_from, end_date)
        out = {
            key: entry['value']
            for key, entry in quarters.items()
            if entry['value'] is not None
        }
        if decumulate and ytd:
            for key, value in self._decumulate(quarters, ytd).items():
                out.setdefault(key, value)
        if read_from != start_date:
            cutoff = start_date.isoformat()
            out = {k: v for k, v in out.items() if k[0] >= cutoff}
        return out

    @staticmethod
    def _decumulate(quarters, ytd):
        """Single quarters derived from cumulative chains: ``{(end, 'QR'): value}``.

        ``quarters`` are the reported facts (keyed ``(end, type)``; QR entries
        carry their ``start``) and ``ytd`` the 6/9-month facts keyed
        ``(start, end)``. Within one start date, consecutive cumulative facts a
        quarter apart differ by exactly the quarter that ends at the later one.
        """
        chains = {}
        for (start, end), entry in ytd.items():
            chains.setdefault(start, {})[end] = entry['value']
        for (end, ptype), entry in quarters.items():
            if ptype == 'QR' and entry.get('start') in chains:
                chains[entry['start']].setdefault(end, entry['value'])

        derived = {}
        for start, points in chains.items():
            ends = sorted(points)
            for prev, nxt in zip(ends, ends[1:]):
                step = (datetime.strptime(nxt, '%Y-%m-%d')
                        - datetime.strptime(prev, '%Y-%m-%d')).days
                if not (QUARTER_STEP_DAYS[0] <= step <= QUARTER_STEP_DAYS[1]):
                    continue
                a, b = points[prev], points[nxt]
                if a is None or b is None:
                    continue
                key = (nxt, 'QR')
                if key in quarters and quarters[key]['value'] is not None:
                    continue   # reported quarter wins
                derived.setdefault(key, b - a)
        return derived

    def _classify_facts(self, facts, is_instant, start_date, end_date):
        """Filter to 10-K/10-Q facts in the date range, classify and dedupe
        (latest filing wins).

        Returns ``(quarters, ytd)``: ``quarters`` maps ``(end, 'QR'|'FY')`` to
        an entry dict (value, filed, form, start); ``ytd`` maps
        ``(start, end)`` to the entry for 6- and 9-month cumulative facts.
        """
        ytd_facts = {}
        # Filter to 10-K and 10-Q filings only (most reliable)
        valid_forms = {'10-K', '10-K/A', '10-Q', '10-Q/A'}
        filtered = [f for f in facts if f.get('form') in valid_forms]

        # Deduplicate: for each unique period, keep the most recently
        # filed value. EDGAR returns duplicates because the same figure
        # appears in multiple filings (e.g. Q1 revenue restated in 10-K).
        period_facts = {}
        for fact in filtered:
            period_end = fact.get('end')
            if not period_end:
                # Instant facts use 'end' for the point-in-time date
                continue

            # Apply date range filter
            try:
                pe_date = datetime.strptime(period_end, '%Y-%m-%d').date()
            except (ValueError, TypeError):
                continue

            if start_date and pe_date < start_date:
                continue
            if end_date and pe_date > end_date:
                continue

            # Determine period type from form and duration
            form = fact.get('form', '')
            start = fact.get('start')  # None for instant facts

            if is_instant:
                # For balance sheet items, determine period from filing form
                period_type = 'FY' if '10-K' in form else 'QR'
            else:
                # For duration facts, classify by period length.
                # EDGAR returns three kinds of duration facts:
                #   ~60-115 days  → true single quarter (Q1/Q2/Q3)
                #   ~150-290 days → cumulative YTD (Q1+Q2, Q1+Q2+Q3, etc.)
                #   ~300-380 days → full fiscal year (FY)
                # We only want single-quarter and FY; skip YTD cumulative.
                # Duration facts MUST have a start date; skip if missing
                # (these are metadata/instant entries that don't represent
                # actual financial period data).
                if not start:
                    continue

                try:
                    start_dt = datetime.strptime(start, '%Y-%m-%d').date()
                    duration_days = (pe_date - start_dt).days
                except (ValueError, TypeError):
                    continue

                if duration_days > 300:
                    # A ~12-month figure is only a fiscal year when it comes
                    # from an annual report. Some companies (e.g. AMZN) also
                    # report trailing-twelve-month figures in their 10-Qs;
                    # classifying those as FY put an "FY" at every quarter end,
                    # and get_fundamentals then dropped every real quarter that
                    # shared the date. Skip TTM figures like YTD ones.
                    if not form.startswith('10-K'):
                        continue
                    period_type = 'FY'
                elif duration_days <= QUARTER_STEP_DAYS[1]:
                    # True single quarter, up to 17 weeks (the long quarter
                    # of a 53-week 12/12/12/16-week year).
                    period_type = 'QR'
                else:
                    # Cumulative YTD (6- or 9-month): kept aside for
                    # de-cumulation, latest filing wins per (start, end).
                    ykey = (start, period_end)
                    filed = fact.get('filed', '')
                    prev = ytd_facts.get(ykey)
                    if not prev or filed > prev.get('filed', ''):
                        ytd_facts[ykey] = {'value': fact.get('val'), 'filed': filed}
                    continue

            # Deduplicate: keep the fact with the latest filing date
            key = (period_end, period_type)
            filed = fact.get('filed', '')
            existing = period_facts.get(key)
            if not existing or filed > existing.get('filed', ''):
                period_facts[key] = {
                    'value': fact.get('val'),
                    'filed': filed,
                    'form': form,
                    'start': start,
                    'period_end': period_end,
                    'period_type': period_type,
                }

        return period_facts, ytd_facts

    def _detect_fy_end_month(self, all_periods):
        """
        Detect the company's fiscal year end month from the FY records.

        Looks at all periods classified as FY and finds the most common
        ending month. Returns 12 (December) as default if no FY records
        are found.
        """
        fy_months = []
        for period_end_str, period_type in all_periods:
            if period_type == 'FY':
                try:
                    pe = datetime.strptime(period_end_str, '%Y-%m-%d').date()
                    fy_months.append(snap_month_end(pe).month)
                except (ValueError, TypeError):
                    continue

        if not fy_months:
            return 12  # default to calendar year

        # Return the most common FY end month
        from collections import Counter
        return Counter(fy_months).most_common(1)[0][0]

    def _determine_fiscal_quarter(self, period_end_str, period_type,
                                   fy_end_month=12):
        """
        Determine the fiscal quarter label and fiscal year from the
        period end date, relative to the company's fiscal year end month.

        For a company with FY ending in month M:
          Q1 ends ~3 months after FY end  (M+3)
          Q2 ends ~6 months after FY end  (M+6)
          Q3 ends ~9 months after FY end  (M+9)
          Q4 ends at FY end               (M)

        Examples:
          Calendar FY (Dec): Q1=Mar, Q2=Jun, Q3=Sep, Q4=Dec
          Apple FY (Sep):    Q1=Dec, Q2=Mar, Q3=Jun, Q4=Sep

        The end date is snapped first (``snap_month_end``): 52/53-week
        calendars end periods in the first days of a month, which belong to
        the month before (JNJ 2021-04-04 → Q1; 2021-01-03 FY → fiscal 2020).

        Returns: ('Q1'|'Q2'|'Q3'|'Q4'|'FY', fiscal_year)
        """
        try:
            pe = datetime.strptime(period_end_str, '%Y-%m-%d').date()
        except (ValueError, TypeError):
            return None, None
        pe = snap_month_end(pe)

        if period_type == 'FY':
            return 'FY', pe.year

        month = pe.month

        # Calculate how many months past the FY end this period falls.
        # months_past_fy_end == 0 means same month as FY end (i.e. Q4).
        months_past_fy_end = (month - fy_end_month) % 12

        # Map to fiscal quarter:
        #   1-3 months after FY end → Q1
        #   4-6 months after FY end → Q2
        #   7-9 months after FY end → Q3
        #   10-12 (or 0) months after FY end → Q4
        if months_past_fy_end == 0:
            # Same month as FY end — this is Q4
            # But if it's also tagged as QR (not FY), it's a true Q4
            quarter = 'Q4'
        elif months_past_fy_end <= 3:
            quarter = 'Q1'
        elif months_past_fy_end <= 6:
            quarter = 'Q2'
        elif months_past_fy_end <= 9:
            quarter = 'Q3'
        else:
            quarter = 'Q4'

        # Determine fiscal year: for non-calendar FY companies,
        # quarters after the FY end month belong to the NEXT fiscal year.
        # e.g. Apple FY ends Sep 2024, so Oct-Dec 2024 is FY2025 Q1.
        if fy_end_month != 12 and month > fy_end_month:
            fiscal_year = pe.year + 1
        else:
            fiscal_year = pe.year

        return quarter, fiscal_year

    # ---------------------------------------------------------
    # Q4 Derivation
    # ---------------------------------------------------------
    # Fields where Q4 = FY - (Q1 + Q2 + Q3)
    DURATION_FIELDS = [
        'revenue', 'cost_of_revenue', 'gross_profit',
        'operating_expenses', 'operating_income', 'net_income',
        'research_and_development', 'sga_expense',
        'operating_cash_flow', 'capex', 'free_cash_flow',
        # Financial sector duration fields
        'net_interest_income', 'noninterest_income',
        'noninterest_expense', 'provision_for_credit_losses',
        'premiums_earned', 'investment_income',
    ]

    # Fields where Q4 value = FY value (point-in-time snapshots)
    INSTANT_FIELDS = [
        'total_assets', 'total_liabilities', 'total_equity',
        'cash_and_equivalents', 'total_debt', 'shares_outstanding',
    ]

    # eps_basic / eps_diluted are NUMERIC(10,4): |value| must be < 10^6.
    MAX_ABS_EPS = 1_000_000

    # How far shares_outstanding may stray from the FY-implied share count
    # before it's treated as nonsense. Wide on purpose: split restatements put
    # legitimate values up to ~40x apart; garbage cover-page counts are off by
    # many orders of magnitude.
    SHARES_SANITY_FACTOR = 1000.0

    @staticmethod
    def _implied_shares(fy_rec):
        """FY net income / FY EPS (diluted, else basic), or None if unknown."""
        ni = fy_rec.get('net_income')
        eps = fy_rec.get('eps_diluted') or fy_rec.get('eps_basic')
        if not ni or not eps:
            return None
        implied = abs(ni / eps)
        return implied or None

    @classmethod
    def _shares_plausible(cls, fy_rec, shares, tolerance=None):
        """Is ``shares`` within ``tolerance``x of the FY's implied share count?

        Returns True when the implied count can't be computed (nothing to
        check against, so keep the existing behaviour).
        """
        tolerance = tolerance or cls.SHARES_SANITY_FACTOR
        implied = cls._implied_shares(fy_rec)
        if implied is None:
            return True
        ratio = abs(shares) / implied
        return (1 / tolerance) <= ratio <= tolerance

    def _derive_q4_records(self, records, unmatched=()):
        """
        Derive Q4 records from FY - (Q1 + Q2 + Q3) for each fiscal year.

        Many companies don't file a separate 10-Q for Q4 — they go
        straight to the 10-K. This means quarterly XBRL data has Q1-Q3
        but Q4 is missing. We can derive it by subtraction.

        For duration fields (income statement, cash flow):
            Q4 = FY - (Q1 + Q2 + Q3)
        For instant fields (balance sheet):
            Q4 = FY snapshot (same point in time)
        For EPS:
            Derived from Q4 net income / Q4 shares outstanding

        Fiscal years ending on an ``unmatched`` date have a full year and
        quarters on different bases: only their balance sheet, net income and
        cash flow are filled (a spin-off leaves those totals alone).
        """
        # Group records by fiscal year
        by_year = {}
        for r in records:
            fy = r['fiscal_year']
            pt = r['period_type']
            by_year.setdefault(fy, {})[pt] = r

        derived = []
        for fy, periods in by_year.items():
            # Only derive if we have FY and Q4 is missing or empty
            if 'FY' not in periods:
                continue

            if 'Q4' in periods:
                # Check if the existing Q4 has any duration data populated.
                # If it's all None (e.g. only balance sheet instant facts
                # from a 10-K with the same period_end), treat it as empty
                # and derive the duration fields.
                existing_q4 = periods['Q4']
                has_duration_data = any(
                    existing_q4.get(f) is not None
                    for f in self.DURATION_FIELDS
                )
                if has_duration_data:
                    continue  # Q4 already has real data, skip derivation

            # Need at least Q1-Q3 to derive Q4
            quarters_present = [q for q in ('Q1', 'Q2', 'Q3') if q in periods]
            if len(quarters_present) < 3:
                self.logger.debug(
                    f"FY {fy}: cannot derive Q4 — only have "
                    f"{quarters_present} (need Q1, Q2, Q3)"
                )
                continue

            fy_rec = periods['FY']
            q1, q2, q3 = periods['Q1'], periods['Q2'], periods['Q3']

            q4 = {
                'period_end': fy_rec['period_end'],  # Q4 ends same day as FY
                'period_type': 'Q4',
                'fiscal_year': fy,
            }

            if is_unmatched(fy_rec['period_end'], unmatched):
                self.logger.warning(
                    f"FY {fy}: the full year was restated and its quarters "
                    f"weren't; leaving Q4 empty except net income and cash flow")
                fy_rec = {f: v for f, v in fy_rec.items() if f in self.INSTANT_FIELDS
                          or f in BASIS_FREE or f in ('period_end', '_gp_tagged')}

            # Duration fields: Q4 = FY - (Q1 + Q2 + Q3)
            for field in self.DURATION_FIELDS:
                fy_val = fy_rec.get(field)
                q1_val = q1.get(field)
                q2_val = q2.get(field)
                q3_val = q3.get(field)

                if all(v is not None for v in (fy_val, q1_val, q2_val, q3_val)):
                    q4[field] = fy_val - (q1_val + q2_val + q3_val)
                else:
                    q4[field] = None

            # A cost can't be negative: the year and its quarters used different
            # tags (CAT's cost of revenue).
            for field in NEVER_NEGATIVE:
                if (q4.get(field) or 0) < 0 and min(
                        r.get(field) or 0 for r in (fy_rec, q1, q2, q3)) >= 0:
                    q4[field] = None

            # Gross profit tagged in some periods and derived in others doesn't
            # subtract (EXEL's Q4 came out at 1.6x revenue): use the cost line
            # throughout, or leave it empty.
            year = (fy_rec, q1, q2, q3)
            if len({bool(r.get('_gp_tagged')) for r in year}) > 1:
                costs = [r.get('_cost') for r in year]
                q4['gross_profit'] = (
                    q4['revenue'] - (costs[0] - sum(costs[1:]))
                    if q4['revenue'] is not None and None not in costs else None)
            drop_impossible_gross_profit(q4)

            # Instant fields: copy from FY (same point-in-time snapshot)
            for field in self.INSTANT_FIELDS:
                q4[field] = fy_rec.get(field)

            # EPS: derive from Q4 net income / shares rather than
            # subtracting per-share figures (which don't subtract cleanly
            # due to share count changes across quarters) — but only when
            # the share count is believable. shares_outstanding is a cover-
            # page snapshot and can be nonsense for the derivation (GEHC's
            # pre-spin-off FY2022 10-K reports 100 shares → Q4 EPS of
            # 5,550,000, which overflowed NUMERIC(10,4) and rolled back the
            # whole save). Cross-check it against the FY's own implied share
            # count (FY net income / FY EPS). The tolerance is deliberately
            # wide: EDGAR restates FY EPS after stock splits (AAPL, NVDA,
            # GOOGL… up to ~40x apart from the as-of share count), and those
            # years should keep the existing NI/shares behaviour. Only a
            # nonsensical count (GEHC: ~4.5 million x off) is replaced — by
            # the implied FY share count, not by subtracting per-share
            # figures (subtraction mixes split-adjusted and unadjusted EPS).
            q4_ni = q4.get('net_income')
            q4_shares = q4.get('shares_outstanding')
            if q4_shares and not self._shares_plausible(fy_rec, q4_shares):
                implied = self._implied_shares(fy_rec)
                self.logger.warning(
                    f"FY {fy}: shares_outstanding={q4_shares} is implausible vs "
                    f"FY net income / EPS (implied {implied:,.0f}); using the "
                    f"implied count for Q4 EPS"
                )
                q4_shares = implied
            if q4_ni is not None and q4_shares and q4_shares != 0:
                q4['eps_basic'] = round(q4_ni / q4_shares, 4)
                q4['eps_diluted'] = round(q4_ni / q4_shares, 4)
            else:
                # Fall back to subtraction if we can't compute from shares
                for eps_field in ('eps_basic', 'eps_diluted'):
                    fy_val = fy_rec.get(eps_field)
                    q1_val = q1.get(eps_field)
                    q2_val = q2.get(eps_field)
                    q3_val = q3.get(eps_field)
                    if all(v is not None for v in (fy_val, q1_val, q2_val, q3_val)):
                        q4[eps_field] = round(
                            fy_val - (q1_val + q2_val + q3_val), 4
                        )
                    else:
                        q4[eps_field] = None

            # Last-ditch guard: a value the eps columns (NUMERIC(10,4)) can't
            # hold is certainly wrong, and would abort the ticker's whole save.
            for eps_field in ('eps_basic', 'eps_diluted'):
                v = q4.get(eps_field)
                if v is not None and abs(v) >= self.MAX_ABS_EPS:
                    self.logger.warning(
                        f"FY {fy}: derived Q4 {eps_field}={v} is implausible; "
                        f"storing NULL"
                    )
                    q4[eps_field] = None

            # Compute ratios on the derived Q4 record
            q4.update(self._compute_ratios(q4))

            self.logger.info(
                f"Derived Q4 {fy} from FY - (Q1+Q2+Q3) "
                f"(period_end: {q4['period_end']})"
            )
            derived.append(q4)

        return derived

    # ---------------------------------------------------------
    # Main Fetch Method
    # ---------------------------------------------------------
    #: Read quarters companyfacts hasn't caught up with from the filings
    #: themselves (``price_retrival/edgar_filings.py``). The test suite turns it
    #: off (network); set it per instance or pass ``fill_from_filings``.
    fill_from_filings = True
    #: Put each fiscal year on one basis before deriving Q4 (``edgar_basis``).
    settle_basis = True

    def _period_records(self, ticker, facts_json, start_date, end_date):
        """One record per reported period in ``facts_json`` (no derived Q4),
        or None when there is nothing in the date range."""
        # Extract each field
        extracted = {}
        for db_column in XBRL_TAG_MAP:
            extracted[db_column] = self._extract_facts(
                facts_json, db_column, start_date, end_date
            )
        # Inputs to derived columns (not stored themselves)
        components = {
            name: self._extract_facts(facts_json, name, start_date, end_date,
                                      tags=tags, instant=name in COMPONENT_INSTANT,
                                      largest=name in LARGEST_WINS)
            for name, tags in COMPONENT_TAGS.items()
        }

        # Collect all unique (period_end, period_type) keys across all fields
        all_periods = set()
        for field_data in extracted.values():
            all_periods.update(field_data.keys())

        # Collect periods that have data from duration fields (income
        # statement, cash flow). These are reliable because duration
        # facts require a start date, which we enforce in
        # _deduplicate_facts — so filing-date ghost entries can't
        # sneak through. We use this to validate quarterly periods.
        duration_columns = [
            col for col in XBRL_TAG_MAP if col not in INSTANT_TAGS
        ]
        periods_with_duration_data = {
            key for col in duration_columns
            for key in extracted[col].keys()
        }

        # Filter: only keep periods that have at least one duration field
        # populated. Duration facts require a start date (enforced in
        # _deduplicate_facts), so filing-date ghost entries can't sneak
        # through. This eliminates all ghost records regardless of whether
        # they're QR or FY classified.
        all_periods = {
            (pe, pt) for pe, pt in all_periods
            if (pe, pt) in periods_with_duration_data
        }

        # Also filter out QR records that share period_end with an FY
        # record — these are balance-sheet-only artefacts from 10-K filings.
        fy_period_ends = {
            pe for pe, pt in all_periods if pt == 'FY'
        }
        all_periods = {
            (pe, pt) for pe, pt in all_periods
            if not (pt == 'QR' and pe in fy_period_ends)
        }

        if not all_periods:
            self.logger.warning(f"No fundamental data found for {ticker} in date range")
            return None

        # Detect the company's fiscal year end month
        fy_end_month = self._detect_fy_end_month(all_periods)
        if fy_end_month != 12:
            self.logger.info(
                f"{ticker} has non-calendar fiscal year "
                f"(FY ends in month {fy_end_month})"
            )

        # Build records: one dict per period
        records = []
        data_fields = list(XBRL_TAG_MAP.keys())  # all mappable fields

        for period_end_str, raw_period_type in sorted(all_periods):
            period_type, fiscal_year = self._determine_fiscal_quarter(
                period_end_str, raw_period_type, fy_end_month
            )
            if not period_type:
                continue

            record = {
                'period_end': period_end_str,
                'period_type': period_type,
                'fiscal_year': fiscal_year,
            }

            # Fill in each field
            for db_column in XBRL_TAG_MAP:
                key = (period_end_str, raw_period_type)
                record[db_column] = extracted[db_column].get(key)

            # Skip records where every data field is None — these are
            # ghost entries from filing-date instant facts or other
            # metadata that don't represent real financial periods.
            if not any(record.get(f) is not None for f in data_fields):
                continue

            record['_gp_tagged'] = record.get('gross_profit') is not None
            record['_cost'] = components['cost_of_revenue_incl_da'].get(key)
            derive_fields(record, {name: values.get(key)
                                   for name, values in components.items()})

            # Compute free_cash_flow if not directly available
            if record.get('free_cash_flow') is None:
                ocf = record.get('operating_cash_flow')
                capex = record.get('capex')
                if ocf is not None and capex is not None:
                    record['free_cash_flow'] = ocf - capex

            records.append(record)

        settle_gross_profit(records)
        for record in records:
            drop_impossible_gross_profit(record)
            record.update(self._compute_ratios(record))
        return records

    def get_fundamentals(self, ticker, start_date=None, end_date=None,
                         save_to_db=True, replace=False, fill_from_filings=None):
        """
        Fetch fundamental data for a stock from SEC EDGAR.

        Args:
            ticker:      Stock ticker symbol (e.g. 'AAPL', 'PFE').
            start_date:  Start date as 'YYYY-MM-DD' string or date.
                         If None, fetches all available data.
            end_date:    End date as 'YYYY-MM-DD' string or date.
                         If None, fetches up to present.
            save_to_db:  If True and db_config was provided, save
                         directly to PostgreSQL.
            replace:     Delete the stock's stored EDGAR rows before saving
                         (one transaction). Full history only: refused with
                         a start or end date, which would drop the rest.
            fill_from_filings: When companyfacts lags the company's filings,
                         merge the newer 10-Q/10-K XBRL instances in first
                         (default: the ``fill_from_filings`` attribute, True).
                         ``self.last_filings_used`` lists what was added.

        Returns:
            List of dicts (one per period), or None on error.
        """
        if replace and (start_date or end_date):
            raise ValueError("replace=True needs a full-history fetch (no start/end date)")
        self.last_save_ok = None

        # Parse dates
        if isinstance(start_date, str):
            start_date = datetime.strptime(start_date, '%Y-%m-%d').date()
        if isinstance(end_date, str):
            end_date = datetime.strptime(end_date, '%Y-%m-%d').date()

        # Resolve ticker → CIK
        company_info = self.resolve_ticker(ticker)
        if not company_info:
            self.logger.error(
                f"Ticker '{ticker}' not found in SEC company list. "
                "Check the symbol or try the full company name."
            )
            return None

        self.logger.info(
            f"Resolved {ticker} → CIK {company_info['cik']} "
            f"({company_info['name']})"
        )

        # Fetch company facts
        facts_json = self._fetch_company_facts(company_info['cik_padded'])
        if not facts_json:
            return None
        self.last_filings_used = []
        if self.fill_from_filings if fill_from_filings is None else fill_from_filings:
            from price_retrival.edgar_filings import fill_from_filings as _fill
            self.last_filings_used = _fill(self, company_info['cik'],
                                           company_info['cik_padded'], facts_json)

        # One basis per fiscal year, so FY - (Q1 + Q2 + Q3) means something
        # (financials-coverage D11). EPS stays on the latest filing, which is
        # the split-adjusted one.
        self.last_basis_report = {}
        settled = facts_json
        if self.settle_basis:
            settled, self.last_basis_report = one_basis(
                facts_json,
                {**{c: t for c, t in XBRL_TAG_MAP.items()
                    if c not in INSTANT_TAGS and not c.startswith('eps_')},
                 **{c: t for c, t in COMPONENT_TAGS.items() if c not in COMPONENT_INSTANT}},
                keep_latest=BASIS_FREE)
        records = self._period_records(ticker, settled, start_date, end_date)
        if not records:
            return None

        self.logger.info(
            f"Extracted {len(records)} periods for {ticker} "
            f"({company_info['name']})"
        )

        # Derive Q4 records where missing (FY - Q1 - Q2 - Q3)
        derived_q4 = self._derive_q4_records(
            records, unmatched_years(self.last_basis_report))
        if derived_q4:
            # Remove any empty Q4 records that the derivation is replacing
            derived_keys = {(r['fiscal_year'], r['period_type']) for r in derived_q4}
            records = [
                r for r in records
                if (r['fiscal_year'], r['period_type']) not in derived_keys
            ]
            records.extend(derived_q4)
            # Re-sort so Q4 sits in the right chronological position
            records.sort(key=lambda r: (r['period_end'], r['period_type']))
            self.logger.info(
                f"Derived {len(derived_q4)} Q4 record(s) for {ticker}"
            )

        # Full years keep their latest, restated figures: that is what the next
        # year is compared with. Only the quarters and Q4 need one basis.
        if self.last_basis_report:
            latest = {r['period_end']: r for r in self._period_records(
                          ticker, facts_json, start_date, end_date) or []
                      if r['period_type'] == 'FY'}
            records = [latest.get(r['period_end'], r) if r['period_type'] == 'FY' else r
                       for r in records]

        for record in records:
            record.pop('_cost', None)
            record.pop('_gp_tagged', None)

        # Save to DB
        if save_to_db and self.db_config:
            stock_id = self._get_or_create_stock(
                ticker.upper(), company_info['name']
            )
            saved = False
            if stock_id:
                saved = self._save_fundamentals_to_db(stock_id, records, replace=replace)
            self.last_save_ok = bool(saved)
            if stock_id:
                if saved:
                    self._log_fetch(
                        stock_id, 'fundamentals',
                        start_date or date(2000, 1, 1),
                        end_date or date.today(),
                        len(records), 'success'
                    )
                else:
                    self._log_fetch(
                        stock_id, 'fundamentals',
                        start_date or date(2000, 1, 1),
                        end_date or date.today(),
                        0, 'error', 'Failed to save to database'
                    )

        return records

    # ---------------------------------------------------------
    # Compute Ratios
    # ---------------------------------------------------------
    def _compute_ratios(self, record):
        """
        Compute derived ratios from raw fundamentals.
        Returns a dict of ratio values (or None if inputs missing).

        For financial-sector companies where 'revenue' is null,
        we use an effective revenue proxy for margin calculations:
          - Banks: net_interest_income + noninterest_income
          - Insurers: premiums_earned + investment_income
          - Otherwise: falls back to standard revenue
        """
        ratios = {}

        revenue = record.get('revenue')
        gross_profit = record.get('gross_profit')
        operating_income = record.get('operating_income')
        net_income = record.get('net_income')
        total_equity = record.get('total_equity')
        total_debt = record.get('total_debt')

        # Financial sector fields
        net_interest_income = record.get('net_interest_income')
        noninterest_income = record.get('noninterest_income')
        premiums_earned = record.get('premiums_earned')
        investment_income = record.get('investment_income')

        # Determine effective revenue for margin calculations.
        # For banks/investment banks: NII + non-interest income.
        # For insurers: premiums + investment income.
        # Standard companies: use revenue as-is.
        effective_revenue = revenue
        if not effective_revenue:
            if net_interest_income is not None or noninterest_income is not None:
                # Bank-style: sum whichever components are available
                effective_revenue = (net_interest_income or 0) + (noninterest_income or 0)
                if effective_revenue == 0:
                    effective_revenue = None
            elif premiums_earned is not None:
                effective_revenue = (premiums_earned or 0) + (investment_income or 0)
                if effective_revenue == 0:
                    effective_revenue = None

        # Gross margin
        if revenue and gross_profit and revenue != 0:
            ratios['gross_margin'] = round(gross_profit / revenue, 4)
        else:
            ratios['gross_margin'] = None

        # Operating margin
        if effective_revenue and operating_income and effective_revenue != 0:
            ratios['operating_margin'] = round(operating_income / effective_revenue, 4)
        else:
            ratios['operating_margin'] = None

        # Net margin
        if effective_revenue and net_income and effective_revenue != 0:
            ratios['net_margin'] = round(net_income / effective_revenue, 4)
        else:
            ratios['net_margin'] = None

        # Return on equity
        if net_income and total_equity and total_equity != 0:
            ratios['roe'] = round(net_income / total_equity, 4)
        else:
            ratios['roe'] = None

        # Debt to equity
        if total_debt and total_equity and total_equity != 0:
            ratios['debt_to_equity'] = round(total_debt / total_equity, 4)
        else:
            ratios['debt_to_equity'] = None

        # P/E ratio — requires a current stock price, which we don't
        # have in this context. Leave as None; can be computed later
        # by joining with price data.
        ratios['pe_ratio'] = None

        return ratios

    # ---------------------------------------------------------
    # Save to Database
    # ---------------------------------------------------------
    def _save_fundamentals_to_db(self, stock_id, records, replace=False):
        """
        Upsert fundamental records into the fundamentals table.
        Uses ON CONFLICT to handle re-fetches gracefully.

        With ``replace``, the stock's existing ``source = 'edgar'`` rows are
        deleted first, in the same transaction as the insert, so a relabelled
        period can't leave its old row behind (fundamentals-quality D4). A
        failure rolls back both.
        """
        if not self.db_conn or self.db_conn.closed:
            if not self.connect_db():
                return False

        columns = [
            'stock_id', 'period_end', 'period_type', 'fiscal_year',
            'revenue', 'cost_of_revenue', 'gross_profit',
            'operating_expenses', 'operating_income', 'net_income',
            'eps_basic', 'eps_diluted',
            'research_and_development', 'sga_expense',
            'total_assets', 'total_liabilities', 'total_equity',
            'cash_and_equivalents', 'total_debt',
            'operating_cash_flow', 'capex', 'free_cash_flow',
            'pe_ratio', 'debt_to_equity', 'gross_margin',
            'operating_margin', 'net_margin', 'roe',
            'shares_outstanding',
            # Financial sector columns
            'net_interest_income', 'noninterest_income',
            'noninterest_expense', 'provision_for_credit_losses',
            'premiums_earned', 'investment_income',
            'source',
        ]

        # Build tuples for execute_values
        rows = []
        for r in records:
            row = (
                stock_id,
                r['period_end'],
                r['period_type'],
                r['fiscal_year'],
                r.get('revenue'),
                r.get('cost_of_revenue'),
                r.get('gross_profit'),
                r.get('operating_expenses'),
                r.get('operating_income'),
                r.get('net_income'),
                r.get('eps_basic'),
                r.get('eps_diluted'),
                r.get('research_and_development'),
                r.get('sga_expense'),
                r.get('total_assets'),
                r.get('total_liabilities'),
                r.get('total_equity'),
                r.get('cash_and_equivalents'),
                r.get('total_debt'),
                r.get('operating_cash_flow'),
                r.get('capex'),
                r.get('free_cash_flow'),
                r.get('pe_ratio'),
                r.get('debt_to_equity'),
                r.get('gross_margin'),
                r.get('operating_margin'),
                r.get('net_margin'),
                r.get('roe'),
                r.get('shares_outstanding'),
                # Financial sector
                r.get('net_interest_income'),
                r.get('noninterest_income'),
                r.get('noninterest_expense'),
                r.get('provision_for_credit_losses'),
                r.get('premiums_earned'),
                r.get('investment_income'),
                'edgar',
            )
            rows.append(row)

        # Build the upsert SQL
        col_names = ', '.join(columns)
        placeholders = ', '.join(['%s'] * len(columns))

        # On conflict, update all data columns (not the key columns)
        update_cols = [c for c in columns
                       if c not in ('stock_id', 'period_end', 'period_type')]
        update_clause = ', '.join(
            f"{c} = EXCLUDED.{c}" for c in update_cols
        )

        insert_sql = f"""
            INSERT INTO fundamentals ({col_names})
            VALUES %s
            ON CONFLICT (stock_id, period_end, period_type)
            DO UPDATE SET {update_clause}
        """

        try:
            deleted = 0
            with self.db_conn.cursor() as cur:
                if replace:
                    cur.execute(
                        "DELETE FROM fundamentals WHERE stock_id = %s AND source = 'edgar'",
                        (stock_id,),
                    )
                    deleted = cur.rowcount
                execute_values(cur, insert_sql, rows)
            self.db_conn.commit()
            self.logger.info(
                f"Saved {len(rows)} fundamental records for stock_id={stock_id}"
                + (f" (replaced {deleted})" if replace else "")
            )
            return True
        except Exception as e:
            self.db_conn.rollback()
            self.logger.error(f"Error saving fundamentals to DB: {e}")
            return False


# =============================================================
# Convenience function
# =============================================================
def fetch_fundamentals(ticker, start_date=None, end_date=None,
                       db_config=None, user_agent=None):
    """
    Quick function to fetch fundamentals without managing the class.

    Args:
        ticker:      Stock ticker symbol
        start_date:  'YYYY-MM-DD' or None
        end_date:    'YYYY-MM-DD' or None
        db_config:   PostgreSQL connection dict, or None to skip DB
        user_agent:  SEC User-Agent string, or reads EDGAR_USER_AGENT env

    Returns:
        List of dicts or None
    """
    with EdgarFundamentalsFetcher(
        db_config=db_config, user_agent=user_agent
    ) as fetcher:
        return fetcher.get_fundamentals(
            ticker, start_date, end_date
        )


# =============================================================
# Example usage
# =============================================================
if __name__ == "__main__":
    from utils.logs import setup_logging
    setup_logging()
    # PostgreSQL on the Ubuntu server
    from db_config import get_db_config
    DB_CONFIG = get_db_config()

    # SEC requires User-Agent — set via env:
    #   export EDGAR_USER_AGENT="Your Name your@email.com"

    with EdgarFundamentalsFetcher(db_config=DB_CONFIG) as fetcher:
        records = fetcher.get_fundamentals(
            ticker='PFE',
            start_date='2020-01-01',
            end_date='2024-12-31',
        )

        if records:
            print(f"\nFetched {len(records)} periods")
            for r in records[:3]:
                print(f"\n  {r['period_type']} ending {r['period_end']}:")
                print(f"    Revenue:  {r.get('revenue'):>15,}" if r.get('revenue') else "    Revenue:  N/A")
                print(f"    R&D:      {r.get('research_and_development'):>15,}" if r.get('research_and_development') else "    R&D:      N/A")
                print(f"    Net Inc:  {r.get('net_income'):>15,}" if r.get('net_income') else "    Net Inc:  N/A")
                # Financial sector fields (populated for banks/insurers)
                if r.get('net_interest_income'):
                    print(f"    NII:      {r.get('net_interest_income'):>15,}")
                if r.get('noninterest_income'):
                    print(f"    NonII:    {r.get('noninterest_income'):>15,}")
                if r.get('provision_for_credit_losses'):
                    print(f"    PCL:      {r.get('provision_for_credit_losses'):>15,}")
                if r.get('premiums_earned'):
                    print(f"    Premiums: {r.get('premiums_earned'):>15,}")
                if r.get('investment_income'):
                    print(f"    InvInc:   {r.get('investment_income'):>15,}")
