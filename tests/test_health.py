"""`rosmerta health` / `rosmerta init` checks (``workflows/health.py``). DB- and network-free."""
from datetime import date, datetime, timezone

import pytest
from click.testing import CliRunner

from workflows import health as hc


# ---------------------------------------------------------------- pure
def test_expected_schema_reads_the_bundle():
    exp = hc.expected_schema()
    assert {'stocks', 'price_bars', 'fundamentals', 'watchlist_members', 'trade',
            'opening_lot'} <= exp['tables']
    assert {'price_hourly', 'v_active_tags', 'v_latest_fundamentals', 'v_watchlists'} <= exp['views']
    assert 'transaction' in exp['tables']


def test_expected_schema_ignores_comments(tmp_path):
    (tmp_path / 'a.sql').write_text("-- CREATE TABLE ghost (x int);\nCREATE TABLE real (x int);\n"
                                    "CREATE OR REPLACE VIEW v_real AS SELECT 1;")
    exp = hc.expected_schema(tmp_path, ['a.sql'])
    assert exp == {'tables': {'real'}, 'views': {'v_real'}}


def test_schema_gaps():
    exp = {'tables': {'a', 'b'}, 'views': {'v'}}
    assert hc.schema_gaps(exp, ['A', 'b'], ['v']) == {'tables': [], 'views': []}
    assert hc.schema_gaps(exp, ['a'], []) == {'tables': ['b'], 'views': ['v']}


def test_overall():
    c = lambda s: hc.Check('x', s, '')  # noqa: E731
    assert hc.overall([c(hc.OK), c(hc.OK)]) == hc.OK
    assert hc.overall([c(hc.OK), c(hc.WARN)]) == hc.WARN
    assert hc.overall([c(hc.WARN), c(hc.FAIL)]) == hc.FAIL
    assert hc.overall([]) == hc.OK


def test_env_checks_never_show_values():
    env = {k: 'secret-value' for k in hc.REQUIRED_ENV}
    checks = hc.env_checks(env)
    assert checks[0].status == hc.OK
    assert all('secret-value' not in c.detail for c in checks)
    assert {c.status for c in checks[1:]} == {hc.WARN}            # flex vars missing
    missing = hc.env_checks({'DB_HOST': 'x'})[0]
    assert missing.status == hc.FAIL and 'email' in missing.detail


def test_flag_stale():
    today = date(2026, 12, 18)                                      # a Friday
    rows = [('core', 'AAA', datetime(2026, 12, 17, 20, tzinfo=timezone.utc)),  # 1 weekday
            ('core', 'BBB', datetime(2026, 12, 14, 20, tzinfo=timezone.utc)),  # 4 weekdays
            ('fx', 'NEW', None),
            ('core', 'CCC', date(2026, 12, 10))]                    # 6 weekdays
    out = hc.flag_stale(rows, today, 2)
    assert [r['symbol'] for r in out] == ['NEW', 'CCC', 'BBB']
    assert out[1]['age'] == 6 and out[0]['last_bar'] is None


# ---------------------------------------------------------------- I/O with fakes
class _Cur:
    def __init__(self, results):
        self.results, self.last = results, None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.last = next(v for k, v in self.results.items() if k in sql)

    def fetchone(self):
        return self.last[0]

    def fetchall(self):
        return self.last


class _Conn:
    def __init__(self, results):
        self.results = results

    def cursor(self):
        return _Cur(self.results)

    def set_session(self, **k):
        pass

    def close(self):
        pass


def test_check_database_ok_and_failure():
    conn = _Conn({'server_version': [('15.14',)]})
    check, c = hc.check_database({'dbname': 'd', 'host': 'h', 'port': 1}, connect=lambda **k: conn)
    assert check.status == hc.OK and '15.14' in check.detail and c is conn

    def boom(**k):
        raise OSError('connection refused')
    check, c = hc.check_database({}, connect=boom)
    assert check.status == hc.FAIL and 'connection refused' in check.detail and c is None


def test_check_schema():
    exp = {'tables': {'stocks', 'trade'}, 'views': {'v_watchlists'}}
    full = _Conn({'information_schema': [('stocks', 'BASE TABLE'), ('trade', 'BASE TABLE'),
                                         ('v_watchlists', 'VIEW')]})
    assert hc.check_schema(full, exp).status == hc.OK
    partial = _Conn({'information_schema': [('stocks', 'BASE TABLE')]})
    c = hc.check_schema(partial, exp)
    assert c.status == hc.FAIL and 'trade' in c.detail and 'v_watchlists' in c.detail
    empty = hc.check_schema(_Conn({'information_schema': []}), exp)
    assert 'empty database' in empty.detail


def test_check_watchlists():
    conn = _Conn({'watchlist_members': [('core', 96), ('fx', 3)]})
    by = {c.name: c for c in hc.check_watchlists(conn)}
    assert by['watchlist: core'].status == hc.OK
    assert by['watchlist: benchmarks'].status == hc.FAIL
    assert 'benchmarks_watchlist.sql' in by['watchlist: benchmarks'].detail


@pytest.mark.parametrize('status, expected', [
    ({'ok': True, 'port_open': True, 'account_type': 'live', 'accounts': 1, 'server_version': 176,
      'clock_skew_s': -0.5, 'latency_ms': 300, 'error': None}, hc.OK),
    ({'ok': False, 'port_open': True, 'error': 'waiting at 2FA'}, hc.WARN),
    ({'ok': False, 'port_open': False, 'error': 'nothing listening'}, hc.FAIL),
])
def test_check_gateway(status, expected):
    assert hc.check_gateway(status_fn=lambda h, p: status).status == expected


def test_check_edgar():
    class R:
        def __init__(self, code):
            self.status_code = code
    seen = {}

    def get(url, headers, timeout):
        seen['ua'] = headers['User-Agent']
        return R(200)
    assert hc.check_edgar('me me@example.com', get=get).status == hc.OK
    assert seen['ua'] == 'me me@example.com'
    bad = hc.check_edgar('x', get=lambda *a, **k: R(403))
    assert bad.status == hc.FAIL and 'User-Agent' in bad.detail
    assert hc.check_edgar(None).status == hc.FAIL


def test_check_log_dir(tmp_path):
    assert hc.check_log_dir(tmp_path / 'logs').status == hc.OK
    blocker = tmp_path / 'f'
    blocker.write_text('x')
    assert hc.check_log_dir(blocker / 'logs').status == hc.WARN


# ---------------------------------------------------------------- CLI
def _patch_services(monkeypatch, db_ok=True, gw=hc.OK, stale=None, report_stale=False):
    import main
    conn = _Conn({})
    monkeypatch.setattr(hc, 'check_database', lambda cfg: (
        hc.Check('PostgreSQL', hc.OK if db_ok else hc.FAIL, 'db'), conn if db_ok else None))
    monkeypatch.setattr(hc, 'check_gateway', lambda: hc.Check('IB Gateway', gw, 'gw'))
    monkeypatch.setattr(hc, 'check_edgar', lambda ua: hc.Check('SEC EDGAR', hc.OK, 'sec'))
    monkeypatch.setattr(hc, 'stale_tickers', lambda c, names, today: stale or [])
    from workflows.refresh_data import scheduled as sr
    monkeypatch.setattr(sr, 'load_staleness_facts', lambda c, names: {})
    monkeypatch.setattr(sr, 'evaluate_staleness', lambda facts, today: {
        'checks': [{'name': 'prices:core', 'value': '2026-12-18', 'age': 0, 'limit': 2,
                    'stale': report_stale, 'note': ''}], 'stale': report_stale})
    return main


def _run(main, *args):
    return CliRunner().invoke(main.cli, ['--no-log-file', 'health', *args], env={'COLUMNS': '160'})


def test_health_all_good(monkeypatch):
    res = _run(_patch_services(monkeypatch))
    assert res.exit_code == 0, res.output
    assert 'All good' in res.output and 'current' in res.output


def test_health_exit_codes(monkeypatch):
    assert _run(_patch_services(monkeypatch, db_ok=False)).exit_code == 1
    assert _run(_patch_services(monkeypatch, gw=hc.FAIL)).exit_code == 1
    assert _run(_patch_services(monkeypatch, gw=hc.WARN)).exit_code == 2
    stale = [{'list': 'core', 'symbol': 'ZZZ', 'last_bar': date(2026, 12, 1), 'age': 13}]
    res = _run(_patch_services(monkeypatch, stale=stale))
    assert res.exit_code == 2 and 'ZZZ' in res.output
    assert _run(_patch_services(monkeypatch, report_stale=True)).exit_code == 2


def test_health_quiet(monkeypatch):
    res = _run(_patch_services(monkeypatch), '-q')
    assert res.exit_code == 0
    assert res.output.strip().startswith('OK PostgreSQL ok; IB Gateway ok; SEC EDGAR ok; data fresh')


def test_health_skips(monkeypatch):
    main = _patch_services(monkeypatch)
    monkeypatch.setattr(hc, 'check_gateway', lambda: pytest.fail('gateway checked'))
    monkeypatch.setattr(hc, 'check_edgar', lambda ua: pytest.fail('edgar checked'))
    assert _run(main, '--no-gateway', '--no-edgar').exit_code == 0


def test_init_lists_next_steps(monkeypatch, tmp_path):
    import main
    conn = _Conn({'information_schema': [], 'watchlist_members': []})
    monkeypatch.setattr(hc, 'check_database', lambda cfg: (hc.Check('PostgreSQL', hc.OK, 'db'), conn))
    monkeypatch.setattr(hc, 'env_checks', lambda env=None: [hc.Check('env: required', hc.FAIL, 'missing email')])
    monkeypatch.setattr('price_retrival.gateway.port_open', lambda *a, **k: False)
    res = CliRunner().invoke(main.cli, ['--no-log-file', 'init'], env={'COLUMNS': '160'})
    assert res.exit_code == 1, res.output
    assert 'cp .env.example .env' in res.output and './db/rebuild.sh' in res.output
