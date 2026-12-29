"""Every IB connection is read-only.

Without ``readonly=True`` ib_insync asks for the open and completed orders. The
Gateway runs with its read-only API on, so it answers with a "write access"
pop-up and the connection waits 10 seconds.
"""
import ast
from pathlib import Path

from price_retrival import portfolio
from price_retrival.ib_api import IBStockDataFetcher

ROOT = Path(__file__).resolve().parents[1]


def _ib_connects():
    """``ib.connect(...)`` / ``self.ib.connect(...)`` calls in the app code."""
    for folder in ('price_retrival', 'workflows', 'data_models', 'dashboards'):
        for path in (ROOT / folder).rglob('*.py'):
            if path.name.startswith('._'):      # macOS metadata, not Python
                continue
            for node in ast.walk(ast.parse(path.read_text())):
                if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                        and node.func.attr in ('connect', 'connectAsync')):
                    owner = node.func.value
                    if getattr(owner, 'attr', getattr(owner, 'id', None)) == 'ib':
                        yield path.relative_to(ROOT), node


def test_every_ib_connection_is_readonly():
    calls = list(_ib_connects())
    assert len(calls) >= 4                      # prices, dividends, portfolio, health
    for path, node in calls:
        flags = {k.arg: getattr(k.value, 'value', None) for k in node.keywords}
        assert flags.get('readonly') is True, f'{path}:{node.lineno} lacks readonly=True'


class _FakeIB:
    def __init__(self):
        self.kwargs = None

    def isConnected(self):
        return False

    def connect(self, *a, **kw):
        self.kwargs = kw

    def sleep(self, *_):
        pass

    def portfolio(self):
        return []

    def disconnect(self):
        pass


def test_price_fetcher_and_portfolio_connect_readonly(monkeypatch):
    fetcher = IBStockDataFetcher(db_config=None)
    fetcher.ib = _FakeIB()
    assert fetcher.connect() and fetcher.ib.kwargs['readonly'] is True
    ib = _FakeIB()
    monkeypatch.setattr(portfolio, 'IB', lambda: ib)
    assert portfolio.fetch_portfolio() == [] and ib.kwargs['readonly'] is True
