"""IB Gateway health check (``price_retrival.gateway``).

Network-free: the TCP probe is monkeypatched and a fake stands in for
``ib_insync.IB``.
"""
from datetime import datetime, timedelta, timezone

import pytest

from price_retrival import gateway as gw


class FakeIB:
    def __init__(self, accounts=('U1234567',), fail=None, version=176, skew_s=0.0):
        self.accounts, self.fail, self.version, self.skew = list(accounts), fail, version, skew_s
        self.connected = False
        self.connect_args = None
        self.client = self

    def connect(self, host, port, clientId, timeout, readonly):
        self.connect_args = dict(host=host, port=port, clientId=clientId, readonly=readonly)
        if self.fail:
            raise self.fail
        self.connected = True

    def isConnected(self):
        return self.connected

    def serverVersion(self):
        return self.version

    def reqCurrentTime(self):
        return datetime.now(timezone.utc) + timedelta(seconds=self.skew)

    def managedAccounts(self):
        return self.accounts

    def disconnect(self):
        self.connected = False


@pytest.fixture
def port_up(monkeypatch):
    monkeypatch.setattr(gw, 'port_open', lambda *a, **k: True)


def test_account_type():
    assert gw.account_type(['DU111']) == 'paper'
    assert gw.account_type(['df9', 'DU1']) == 'paper'
    assert gw.account_type(['U123']) == 'live'
    assert gw.account_type(['U1', 'DU2']) == 'mixed'
    assert gw.account_type([]) == gw.account_type(None) == 'unknown'


def test_status_ok_is_read_only_and_hides_account_ids(port_up):
    ib = FakeIB(skew_s=-2.0)
    s = gw.gateway_status(ib=ib)
    assert s['ok'] and s['api_ok'] and s['account_type'] == 'live' and s['accounts'] == 1
    assert s['server_version'] == 176 and s['clock_skew_s'] == pytest.approx(-2.0, abs=0.5)
    assert ib.connect_args['readonly'] is True
    assert ib.connect_args['clientId'] == gw.HEALTH_CLIENT_ID
    assert not ib.connected                                  # always disconnects
    assert 'U1234567' not in repr(s) and 'U1234567' not in gw.summary_line(s)
    assert gw.summary_line(s).startswith('OK 127.0.0.1:4001 live (1 account)')
    assert gw.exit_code(s) == 0


def test_status_port_closed(monkeypatch):
    monkeypatch.setattr(gw, 'port_open', lambda *a, **k: False)
    s = gw.gateway_status(ib=FakeIB())
    assert not s['ok'] and not s['port_open'] and 'nothing listening' in s['error']
    assert gw.exit_code(s) == 1 and gw.summary_line(s).startswith('DOWN')


def test_status_api_handshake_fails(port_up):
    s = gw.gateway_status(ib=FakeIB(fail=TimeoutError('timed out')))
    assert s['port_open'] and not s['api_ok'] and not s['ok']
    assert '2FA' in s['error'] and 'TimeoutError' in s['error']
    assert gw.exit_code(s) == 2


def test_status_connected_without_accounts(port_up):
    s = gw.gateway_status(ib=FakeIB(accounts=()))
    assert s['api_ok'] and not s['ok'] and 'no accounts' in s['error']
    assert gw.exit_code(s) == 2


def test_port_open_against_a_real_socket():
    import socket
    srv = socket.socket()
    srv.bind(('127.0.0.1', 0))
    srv.listen(1)
    port = srv.getsockname()[1]
    try:
        assert gw.port_open('127.0.0.1', port)
    finally:
        srv.close()
    assert not gw.port_open('127.0.0.1', port, timeout=0.5)
