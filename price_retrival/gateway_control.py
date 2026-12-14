"""Start and stop the headless IB Gateway (IBC + launchd, see ``ops/ibc/``).

IBKR allows one login at a time on a live account, so the Gateway has to be
stopped before using IBKR Mobile or the website, and started again after.

There are two ways the Gateway can be running, and each needs its own stop:

- **Under launchd** (the ``com.rosmerta.ibgateway`` agent is loaded). Killing
  the process would look like a crash and launchd would relaunch it after its
  10-minute throttle, so stop it with ``launchctl bootout``, which also keeps
  it stopped until the next login or ``start``.
- **Started by hand** (``~/ibc/gatewaystartmacos.sh -inline``, agent not
  loaded). Stopped by killing IBC's wrapper scripts and then the Java process
  (see ``IBC_WRAPPERS`` for why the order matters).

``start`` prefers the launch agent when its plist is installed (bootstrap, or
kickstart if already loaded), else runs the IBC script detached. Either way a
full login follows, so IBKR Mobile asks for 2FA.

Nothing here touches credentials; IBC reads them from ``~/ibc/config.ini``.
Every external call goes through injectable callables so tests run without
launchctl, processes or a Gateway.
"""
from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path
from typing import Callable, Optional

from price_retrival.gateway import DEFAULT_HOST, DEFAULT_PORT, port_open

LABEL = 'com.rosmerta.ibgateway'
PLIST = Path.home() / 'Library' / 'LaunchAgents' / f'{LABEL}.plist'
IBC_START = Path.home() / 'ibc' / 'gatewaystartmacos.sh'
#: Matches the IBC-launched Gateway JVM (its main class), not the desktop app.
IBC_PROCESS = 'ibcalpha.ibc.IbcGateway'


def _run(cmd):
    return subprocess.run(cmd, capture_output=True, text=True)


def _popen(cmd):
    return subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, start_new_session=True)


def _domain() -> str:
    return f'gui/{os.getuid()}'


def agent_loaded(run: Callable = _run) -> bool:
    """True when the Gateway launch agent is loaded in this login session."""
    return run(['launchctl', 'print', f'{_domain()}/{LABEL}']).returncode == 0


def ibc_running(run: Callable = _run) -> bool:
    """True when an IBC-managed Gateway process exists."""
    return run(['pgrep', '-f', IBC_PROCESS]).returncode == 0


#: IBC's wrapper scripts. ``ibcstart.sh`` loops: when the JVM exits it relaunches
#: if it finds an autorestart file (left by the daily restart), and its TERM trap
#: only forwards the signal to the JVM. So the wrappers are killed outright first,
#: then the JVM gets a TERM to shut down cleanly.
IBC_WRAPPERS = ('/ibc/scripts/ibcstart.sh', '/ibc/scripts/displaybannerandlaunch.sh',
                '/ibc/gatewaystartmacos.sh')


def _kill_ibc(run: Callable, sleep: Callable) -> None:
    for pattern in IBC_WRAPPERS:
        run(['pkill', '-KILL', '-f', pattern])
    run(['pkill', '-TERM', '-f', IBC_PROCESS])
    if not _wait(lambda: not ibc_running(run), 20, sleep):
        run(['pkill', '-KILL', '-f', IBC_PROCESS])


def _wait(cond: Callable[[], bool], timeout: float, sleep: Callable, step: float = 1.0) -> bool:
    deadline = time.monotonic() + timeout
    while True:
        if cond():
            return True
        if time.monotonic() >= deadline:
            return False
        sleep(step)


def stop(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT, timeout: float = 30.0,
         run: Callable = _run, is_open: Callable = port_open,
         sleep: Callable = time.sleep) -> dict:
    """Stop the Gateway. Returns ``{'ok', 'method', 'message'}``; never raises."""
    method = None
    if agent_loaded(run):
        method = 'launchd'
        res = run(['launchctl', 'bootout', f'{_domain()}/{LABEL}'])
        if res.returncode != 0:
            return {'ok': False, 'method': method,
                    'message': f'launchctl bootout failed: {(res.stderr or "").strip()}'}
        # launchd kills the job's process group; make sure the JVM went too.
        if not _wait(lambda: not ibc_running(run), 10, sleep):
            _kill_ibc(run, sleep)
    elif ibc_running(run):
        method = 'process'
        _kill_ibc(run, sleep)
    elif is_open(host, port):
        return {'ok': False, 'method': None,
                'message': (f'something is listening on {host}:{port} but it is not an '
                            'IBC-managed Gateway (the desktop app?); quit it by hand')}
    else:
        return {'ok': True, 'method': None, 'message': 'the Gateway is not running'}

    if not _wait(lambda: not is_open(host, port), timeout, sleep):
        return {'ok': False, 'method': method,
                'message': f'stop sent, but {host}:{port} is still open after {timeout:.0f}s'}
    note = (' The launch agent stays unloaded until `gateway start` or your next login.'
            if method == 'launchd' else '')
    return {'ok': True, 'method': method,
            'message': f'the Gateway is stopped; you can log in on your phone now.{note}'}


def start(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT,
          run: Callable = _run, popen: Callable = _popen, is_open: Callable = port_open,
          plist: Optional[Path] = None, ibc_start: Optional[Path] = None) -> dict:
    """Start the Gateway. Returns ``{'ok', 'method', 'message'}``; never raises.

    Only launches; it doesn't wait for the login (see ``wait_for_login``).
    """
    plist = PLIST if plist is None else plist
    ibc_start = IBC_START if ibc_start is None else ibc_start
    if ibc_running(run) or is_open(host, port):
        return {'ok': True, 'method': None, 'message': 'the Gateway is already running'}
    if plist.exists():
        if agent_loaded(run):
            cmd, method = ['launchctl', 'kickstart', f'{_domain()}/{LABEL}'], 'launchd'
        else:
            cmd, method = ['launchctl', 'bootstrap', _domain(), str(plist)], 'launchd'
        res = run(cmd)
        if res.returncode != 0:
            return {'ok': False, 'method': method,
                    'message': f'{" ".join(cmd[:2])} failed: {(res.stderr or "").strip()}'}
    elif ibc_start.exists():
        method = 'script'
        try:
            popen(['/bin/bash', str(ibc_start), '-inline'])
        except OSError as exc:
            return {'ok': False, 'method': method, 'message': f'could not run IBC: {exc}'}
    else:
        return {'ok': False, 'method': None,
                'message': f'neither {plist} nor {ibc_start} exists; see ops/ibc/README.md'}
    return {'ok': True, 'method': method,
            'message': 'starting; approve the IBKR Mobile 2FA prompt on your phone'}


def wait_for_login(timeout: float = 180.0, interval: float = 10.0,
                   check: Optional[Callable[[], dict]] = None,
                   sleep: Callable = time.sleep) -> dict:
    """Poll the health check until logged in or ``timeout``; returns the last status."""
    if check is None:
        from price_retrival.gateway import gateway_status
        check = gateway_status
    deadline = time.monotonic() + timeout
    while True:
        status = check()
        if status.get('ok') or time.monotonic() >= deadline:
            return status
        sleep(interval)
