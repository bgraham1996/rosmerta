"""`bulk fundamentals --replace` (fundamentals-quality D4): per-stock delete and
re-save of EDGAR rows in one transaction. No DB, no network."""
import pytest

from price_retrival import bulk_fetch, edgar_api
from price_retrival.edgar_api import EdgarFundamentalsFetcher


@pytest.fixture
def fetcher():
    return EdgarFundamentalsFetcher(db_config=None, user_agent="test test@example.com")


class _Cur:
    def __init__(self, log):
        self.log, self.rowcount = log, 7

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.log.append(("execute", " ".join(sql.split()), params))


class _Conn:
    closed = False

    def __init__(self, fail_insert=False):
        self.log, self.fail_insert = [], fail_insert

    def cursor(self):
        return _Cur(self.log)

    def commit(self):
        self.log.append(("commit",))

    def rollback(self):
        self.log.append(("rollback",))


def _saver(fetcher, monkeypatch, conn):
    fetcher.db_conn = conn

    def fake_execute_values(cur, sql, rows):
        if conn.fail_insert:
            raise RuntimeError("boom")
        cur.log.append(("insert", len(rows)))
    monkeypatch.setattr(edgar_api, "execute_values", fake_execute_values)
    return [{"period_end": "2022-03-31", "period_type": "Q1", "fiscal_year": 2022}]


def test_replace_deletes_then_inserts_in_one_transaction(fetcher, monkeypatch):
    conn = _Conn()
    recs = _saver(fetcher, monkeypatch, conn)
    assert fetcher._save_fundamentals_to_db(42, recs, replace=True) is True
    assert conn.log == [
        ("execute", "DELETE FROM fundamentals WHERE stock_id = %s AND source = 'edgar'", (42,)),
        ("insert", 1), ("commit",)]


def test_upsert_without_replace_deletes_nothing(fetcher, monkeypatch):
    conn = _Conn()
    recs = _saver(fetcher, monkeypatch, conn)
    fetcher._save_fundamentals_to_db(42, recs)
    assert conn.log == [("insert", 1), ("commit",)]


def test_failed_insert_rolls_back_the_delete(fetcher, monkeypatch):
    conn = _Conn(fail_insert=True)
    recs = _saver(fetcher, monkeypatch, conn)
    assert fetcher._save_fundamentals_to_db(42, recs, replace=True) is False
    assert conn.log[-1] == ("rollback",) and ("commit",) not in conn.log


def test_replace_refuses_a_window(fetcher):
    with pytest.raises(ValueError):
        fetcher.get_fundamentals("X", start_date="2021-01-01", replace=True)


def test_bulk_replace_forces_and_passes_through(monkeypatch):
    calls = []

    class FakeFetcher:
        last_save_ok = True

        def __init__(self, **kw):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def get_fundamentals(self, **kw):
            calls.append(kw)
            return [{}]

    monkeypatch.setattr(edgar_api, "EdgarFundamentalsFetcher", FakeFetcher)
    monkeypatch.setattr(bulk_fetch, "get_last_fetch_times",
                        lambda *a, **k: pytest.fail("freshness check must be skipped"))
    res = bulk_fetch.bulk_fetch_fundamentals([{"symbol": "AAA"}], {}, "ua", replace=True)
    assert [r.status for r in res] == ["success"]
    assert calls[0]["replace"] is True
    with pytest.raises(ValueError):
        bulk_fetch.bulk_fetch_fundamentals([{"symbol": "AAA"}], {}, "ua", start="2021-01-01",
                                           replace=True)


def test_cli_replace_rejects_dates():
    from click.testing import CliRunner
    import main
    res = CliRunner().invoke(main.cli, ["bulk", "fundamentals", "--list", "core", "--replace",
                                        "--start", "2021-01-01"])
    assert res.exit_code != 0
    assert "--replace needs the full history" in res.output
