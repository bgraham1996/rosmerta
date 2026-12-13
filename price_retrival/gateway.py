"""IB Gateway health check (read-only).

Answers "is the Gateway up and logged in?" so scheduled jobs can check before
they fetch, and so a headless setup (IBC, see ``ops/ibc/``) can be verified.

Two steps, cheapest first:

1. **Port**: a plain TCP connect to ``host:port``. Fails fast when the
   Gateway isn't running at all.
2. **API**: a read-only ib_insync session with its own client id. It reads
   the server time (clock skew) and the managed accounts. A Gateway that is
   running but logged out, or stuck at a login / 2FA prompt, accepts the
   TCP connection but fails the API handshake.

The account type is inferred from the account ids: paper accounts start
with ``DU`` (or ``DF`` for paper advisor accounts). **Account ids are never
returned or printed**, only the type and count.
"""
from __future__ import annotations

import socket
import time
from datetime import datetime, timezone
from typing import Optional

DEFAULT_HOST = '127.0.0.1'
DEFAULT_PORT = 4001
#: Client id for health checks, kept clear of the fetchers' ids (1, and
#: the per-ticker ids in bulk fetches).
HEALTH_CLIENT_ID = 917
PAPER_PREFIXES = ('DU', 'DF')


def account_type(accounts) -> str:
    """``paper`` / ``live`` / ``mixed`` / ``unknown`` from account ids."""
    accounts = [a for a in (accounts or []) if a]
    if not accounts:
        return 'unknown'
    paper = [a.upper().startswith(PAPER_PREFIXES) for a in accounts]
    if all(paper):
        return 'paper'
    if not any(paper):
        return 'live'
    return 'mixed'


def port_open(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT, timeout: float = 2.0) -> bool:
    """True when something accepts a TCP connection on ``host:port``."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def gateway_status(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT,
                   client_id: int = HEALTH_CLIENT_ID, timeout: float = 8.0,
                   ib=None) -> dict:
    """Check the Gateway; returns a dict (never raises).

    Keys: ``host``, ``port``, ``port_open``, ``api_ok``, ``server_version``,
    ``server_time`` (UTC), ``clock_skew_s`` (server − local), ``account_type``,
    ``accounts`` (count), ``latency_ms`` (API connect), ``ok`` and ``error``.
    ``ib`` lets tests pass a stand-in for ``ib_insync.IB``.
    """
    out = {'host': host, 'port': port, 'port_open': False, 'api_ok': False,
           'server_version': None, 'server_time': None, 'clock_skew_s': None,
           'account_type': 'unknown', 'accounts': 0, 'latency_ms': None,
           'ok': False, 'error': None}
    out['port_open'] = port_open(host, port)
    if not out['port_open']:
        out['error'] = f'nothing listening on {host}:{port} (Gateway not running?)'
        return out
    if ib is None:
        from ib_insync import IB
        ib = IB()
    t0 = time.monotonic()
    try:
        ib.connect(host, port, clientId=client_id, timeout=timeout, readonly=True)
        out['latency_ms'] = round((time.monotonic() - t0) * 1000)
        out['api_ok'] = bool(ib.isConnected())
        try:
            out['server_version'] = ib.client.serverVersion()
        except Exception:
            pass
        server = ib.reqCurrentTime()
        if server is not None:
            if server.tzinfo is None:
                server = server.replace(tzinfo=timezone.utc)
            out['server_time'] = server.astimezone(timezone.utc)
            out['clock_skew_s'] = round((server - datetime.now(timezone.utc)).total_seconds(), 1)
        accounts = ib.managedAccounts()
        out['accounts'] = len(accounts)
        out['account_type'] = account_type(accounts)
        out['ok'] = out['api_ok'] and out['accounts'] > 0
        if out['api_ok'] and not out['accounts']:
            out['error'] = 'API connected but no accounts reported (still logging in?)'
    except Exception as exc:  # noqa: BLE001 - a health check reports, never raises
        out['error'] = (f'port open but the API handshake failed ({type(exc).__name__}: {exc}); '
                        'the Gateway may be logged out or waiting at a login / 2FA prompt')
    finally:
        try:
            if ib.isConnected():
                ib.disconnect()
        except Exception:
            pass
    return out


def summary_line(status: dict) -> str:
    """One line for logs / schedulers."""
    if status['ok']:
        return (f"OK {status['host']}:{status['port']} {status['account_type']} "
                f"({status['accounts']} account{'s' if status['accounts'] != 1 else ''}), "
                f"server v{status['server_version']}, skew {status['clock_skew_s']}s, "
                f"{status['latency_ms']} ms")
    return f"DOWN {status['host']}:{status['port']}: {status['error']}"


def exit_code(status: Optional[dict]) -> int:
    """0 = up and logged in; 1 = port closed; 2 = port open but API not ready."""
    if status and status['ok']:
        return 0
    return 1 if not (status and status['port_open']) else 2
