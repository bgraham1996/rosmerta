"""One-shot readiness checks behind ``rosmerta health`` and ``rosmerta init``.

Board item "Health and Init Command" (Cycle 6). Everything here is read-only:
it connects, asks and reports, and never creates, seeds or fixes anything
(``init`` prints the commands to run instead).

- **Services** (``health``): PostgreSQL (connect + version, latency), the IB
  Gateway (``price_retrival.gateway.gateway_status``, the same check as
  ``rosmerta gateway status``) and SEC EDGAR (one submissions request with the
  configured User-Agent).
- **Freshness** (``health``): the scheduled refresh's own staleness checks
  (``workflows.refresh_data.scheduled.step_staleness``: per-list prices,
  fundamentals, trades), plus the individual tickers whose last hourly bar is
  older than the price limit (``stale_tickers``).
- **Setup** (``init``): ``.env`` variables, the schema against the
  fresh-create bundle (``db/init.sql``, ``db/create/*.sql``; parsed at run time
  so the list can't drift), the seeded watchlists, the log directory and the
  Gateway port.

Each check is a ``Check`` with a status of ``ok``, ``warn`` or ``fail``.
Pure helpers (``expected_schema``, ``schema_gaps``, ``flag_stale``,
``env_checks``, ``overall``) are unit-tested; the I/O functions take their
connections and HTTP getters as arguments where tests need to stand them in.
"""
from __future__ import annotations

import os
import re
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Optional

OK, WARN, FAIL = 'ok', 'warn', 'fail'
ROOT = Path(__file__).resolve().parents[1]
#: Fresh-create bundle files, in rebuild.sh order.
BUNDLE = ('db/init.sql', 'db/create/watchlists.sql', 'db/create/portfolio.sql')
#: Watchlists the refresh and the dashboard expect, with the seed that creates each.
EXPECTED_WATCHLISTS = {
    'core': 'db/db_scripts/seeds/original_core_seed.sql (+ core_expansion_seed.sql)',
    'benchmarks': 'db/db_scripts/seeds/benchmarks_watchlist.sql',
    'holdings': 'db/db_scripts/seeds/holdings_watchlist.sql (add your symbols first)',
    'fx': 'db/db_scripts/seeds/fx_watchlist.sql',
}
#: .env variables: required for the core commands, optional for some.
REQUIRED_ENV = ('DB_HOST', 'DB_PORT', 'DB_NAME', 'DB_USER', 'DB_PASS', 'email')
OPTIONAL_ENV = {
    'IB_FLEX_TOKEN': 'fetch trades / refresh run trades step',
    'IB_FLEX_TRADES_QUERY_ID': 'fetch trades / refresh run trades step',
}
#: EDGAR probe: Apple's submissions file (small, always present).
EDGAR_PROBE_URL = 'https://data.sec.gov/submissions/CIK0000320193.json'


@dataclass
class Check:
    name: str
    status: str
    detail: str
    latency_ms: Optional[int] = None


def overall(checks: Iterable[Check]) -> str:
    """The worst status among ``checks`` (fail > warn > ok)."""
    statuses = {c.status for c in checks}
    return FAIL if FAIL in statuses else WARN if WARN in statuses else OK


# ============================================================
# Schema (pure)
# ============================================================
_TABLE_RE = re.compile(r'^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"?(\w+)"?',
                       re.IGNORECASE | re.MULTILINE)
_VIEW_RE = re.compile(r'^\s*CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+"?(\w+)"?',
                      re.IGNORECASE | re.MULTILINE)


def expected_schema(root: Path = ROOT, files: Iterable[str] = BUNDLE) -> dict:
    """``{'tables': set, 'views': set}`` declared by the fresh-create bundle."""
    tables, views = set(), set()
    for f in files:
        sql = (Path(root) / f).read_text()
        sql = re.sub(r'--[^\n]*', '', sql)                      # drop comments
        tables |= {t.lower() for t in _TABLE_RE.findall(sql)}
        views |= {v.lower() for v in _VIEW_RE.findall(sql)}
    return {'tables': tables, 'views': views}


def schema_gaps(expected: dict, tables: Iterable[str], views: Iterable[str]) -> dict:
    """Expected objects missing from the database: ``{'tables': [...], 'views': [...]}``."""
    tables, views = {t.lower() for t in tables}, {v.lower() for v in views}
    return {'tables': sorted(expected['tables'] - tables),
            'views': sorted(expected['views'] - views)}


# ============================================================
# Environment (pure)
# ============================================================
def env_checks(env: Optional[dict] = None) -> list[Check]:
    """Required and optional ``.env`` variables (values are never shown)."""
    env = dict(os.environ) if env is None else env
    missing = [k for k in REQUIRED_ENV if not env.get(k)]
    out = [Check('env: required', FAIL if missing else OK,
                 f"missing {', '.join(missing)} (copy .env.example to .env)" if missing
                 else f"{len(REQUIRED_ENV)} set")]
    for key, used_by in OPTIONAL_ENV.items():
        out.append(Check(f'env: {key}', OK if env.get(key) else WARN,
                         'set' if env.get(key) else f'not set; needed for {used_by}'))
    return out


# ============================================================
# Services (I/O)
# ============================================================
def check_database(db_config: dict, connect: Optional[Callable] = None):
    """``(Check, conn or None)``. The connection is read-only and left open for
    the caller's other checks (close it when done)."""
    if connect is None:
        import psycopg2
        connect = psycopg2.connect
    t0 = time.monotonic()
    try:
        conn = connect(**db_config)
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute('SHOW server_version')
            version = cur.fetchone()[0]
        ms = round((time.monotonic() - t0) * 1000)
        return Check('PostgreSQL', OK, f"{db_config.get('dbname')} on "
                     f"{db_config.get('host')}:{db_config.get('port')} (server {version})", ms), conn
    except Exception as exc:  # noqa: BLE001 - reported, never raised
        return Check('PostgreSQL', FAIL, f'{type(exc).__name__}: {exc}'.strip()), None


def check_schema(conn, expected: Optional[dict] = None) -> Check:
    """Every table and view of the fresh-create bundle present in ``public``."""
    expected = expected or expected_schema()
    with conn.cursor() as cur:
        cur.execute("SELECT table_name, table_type FROM information_schema.tables "
                    "WHERE table_schema = 'public'")
        rows = cur.fetchall()
    tables = [n for n, t in rows if t == 'BASE TABLE']
    views = [n for n, t in rows if t == 'VIEW']
    gaps = schema_gaps(expected, tables, views)
    n = len(expected['tables']) + len(expected['views'])
    if not tables:
        return Check('schema', FAIL, 'no tables: empty database (create it with db/rebuild.sh)')
    if gaps['tables'] or gaps['views']:
        parts = [f"tables {', '.join(gaps['tables'])}" if gaps['tables'] else '',
                 f"views {', '.join(gaps['views'])}" if gaps['views'] else '']
        return Check('schema', FAIL, 'missing ' + '; '.join(p for p in parts if p)
                     + ' (apply the migrations in db/db_scripts/migrations/)')
    return Check('schema', OK, f'all {n} bundle tables and views present')


def check_watchlists(conn, expected: dict = EXPECTED_WATCHLISTS) -> list[Check]:
    """Member counts for the watchlists the refresh and dashboard rely on."""
    with conn.cursor() as cur:
        cur.execute("SELECT list_name, COUNT(*) FROM watchlist_members GROUP BY list_name")
        counts = dict(cur.fetchall())
    return [Check(f'watchlist: {name}', OK if counts.get(name) else FAIL,
                  f'{counts[name]} members' if counts.get(name) else f'empty; seed {seed}')
            for name, seed in expected.items()]


def check_gateway(host: str = '127.0.0.1', port: int = 4001, status_fn=None) -> Check:
    """IB Gateway health (``gateway status``): logged in = ok, port open but
    not logged in = warn, nothing listening = fail."""
    if status_fn is None:
        from price_retrival.gateway import gateway_status as status_fn
    s = status_fn(host, port)
    if s['ok']:
        return Check('IB Gateway', OK, f"{s['account_type']} ({s['accounts']} account"
                     f"{'s' if s['accounts'] != 1 else ''}), server v{s['server_version']}, "
                     f"skew {s['clock_skew_s']}s", s['latency_ms'])
    return Check('IB Gateway', WARN if s['port_open'] else FAIL, s['error'] or 'not ready')


def check_edgar(user_agent: Optional[str], get: Optional[Callable] = None,
                url: str = EDGAR_PROBE_URL) -> Check:
    """One small SEC request with the configured User-Agent."""
    if not user_agent:
        return Check('SEC EDGAR', FAIL, 'no User-Agent: set `email` in .env')
    if get is None:
        import requests
        get = requests.get
    t0 = time.monotonic()
    try:
        resp = get(url, headers={'User-Agent': user_agent}, timeout=10)
        ms = round((time.monotonic() - t0) * 1000)
        if resp.status_code == 200:
            return Check('SEC EDGAR', OK, 'submissions API reachable', ms)
        hint = ' (SEC refuses requests without a contact User-Agent)' if resp.status_code == 403 else ''
        return Check('SEC EDGAR', FAIL, f'HTTP {resp.status_code}{hint}', ms)
    except Exception as exc:  # noqa: BLE001
        return Check('SEC EDGAR', FAIL, f'{type(exc).__name__}: {exc}')


def check_log_dir(path: Optional[Path] = None) -> Check:
    """The log directory exists (or can be created) and is writable."""
    from utils.logs import default_log_dir
    path = Path(path) if path is not None else default_log_dir()
    try:
        path.mkdir(parents=True, exist_ok=True)
        probe = path / '.health-write-test'
        probe.write_text('ok')
        probe.unlink()
        return Check('log directory', OK, str(path))
    except OSError as exc:
        return Check('log directory', WARN, f'{path}: {exc}')


# ============================================================
# Freshness
# ============================================================
_TICKER_BARS_SQL = """
SELECT wm.list_name, s.symbol, MAX(p.timestamp)
FROM watchlist_members wm
JOIN stocks s ON s.stock_id = wm.stock_id AND s.is_active
LEFT JOIN price_bars p ON p.stock_id = s.stock_id AND p.bar_size = '1 hour'
WHERE wm.list_name = ANY(%s)
GROUP BY wm.list_name, s.symbol
"""


def flag_stale(rows: Iterable[tuple], today: date, max_bdays: int) -> list[dict]:
    """``(list, symbol, last_bar)`` rows → the stale ones, oldest first: no bars
    at all, or a last bar more than ``max_bdays`` weekdays before ``today``."""
    from workflows.refresh_data.scheduled import business_days_between
    out = []
    for lst, sym, last in rows:
        if last is None:
            out.append({'list': lst, 'symbol': sym, 'last_bar': None, 'age': None})
            continue
        last_d = last.date() if isinstance(last, datetime) else last
        age = business_days_between(last_d, today)
        if age > max_bdays:
            out.append({'list': lst, 'symbol': sym, 'last_bar': last_d, 'age': age})
    return sorted(out, key=lambda r: (r['last_bar'] is not None, r['last_bar'] or date.min,
                                      r['list'], r['symbol']))


def stale_tickers(conn, lists: Iterable[str], today: Optional[date] = None,
                  max_bdays: Optional[int] = None) -> list[dict]:
    """Tickers in ``lists`` whose hourly bars are stale (see ``flag_stale``)."""
    from workflows.refresh_data.scheduled import PRICE_MAX_BUSINESS_DAYS
    with conn.cursor() as cur:
        cur.execute(_TICKER_BARS_SQL, (list(lists),))
        rows = cur.fetchall()
    return flag_stale(rows, today or datetime.now(timezone.utc).date(),
                      PRICE_MAX_BUSINESS_DAYS if max_bdays is None else max_bdays)
