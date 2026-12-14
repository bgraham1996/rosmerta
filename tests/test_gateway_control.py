"""Gateway start/stop (``price_retrival.gateway_control``).

No launchctl, processes or Gateway: a fake ``run`` records commands and models
whether the agent is loaded, the IBC process exists and the port is open.
"""
from types import SimpleNamespace

from price_retrival import gateway_control as gc


class Machine:
    def __init__(self, loaded=False, running=False, port=False, bootout_kills=True,
                 jvm_survives_term=False):
        self.loaded, self.running, self.port = loaded, running, port
        self.bootout_kills, self.jvm_survives_term = bootout_kills, jvm_survives_term
        self.cmds, self.launched = [], []

    def run(self, cmd):
        self.cmds.append(cmd)
        rc = 0
        if cmd[:2] == ['launchctl', 'print']:
            rc = 0 if self.loaded else 113
        elif cmd[0] == 'pgrep':
            rc = 0 if self.running else 1
        elif cmd[:2] == ['launchctl', 'bootout']:
            self.loaded = False
            if self.bootout_kills:
                self.running = self.port = False
        elif cmd[:2] in (['launchctl', 'bootstrap'], ['launchctl', 'kickstart']):
            self.loaded = True
            self.launched.append(cmd[1])
        elif cmd[0] == 'pkill' and cmd[-1] == gc.IBC_PROCESS:
            if cmd[1] == '-KILL' or not self.jvm_survives_term:
                self.running = self.port = False
        return SimpleNamespace(returncode=rc, stderr='')

    def is_open(self, host, port):
        return self.port

    def popen(self, cmd):
        self.launched.append(cmd)


def _sleep(_):
    pass


def _pkills(m):
    return [c[1:] for c in m.cmds if c[0] == 'pkill']


def test_stop_under_launchd_uses_bootout():
    m = Machine(loaded=True, running=True, port=True)
    res = gc.stop(run=m.run, is_open=m.is_open, sleep=_sleep)
    assert res['ok'] and res['method'] == 'launchd'
    assert any(c[:2] == ['launchctl', 'bootout'] for c in m.cmds)
    assert not _pkills(m)                       # launchd took the process group down
    assert 'next login' in res['message']


def test_stop_by_hand_kills_wrappers_before_jvm():
    m = Machine(running=True, port=True)
    res = gc.stop(run=m.run, is_open=m.is_open, sleep=_sleep)
    assert res['ok'] and res['method'] == 'process'
    kills = _pkills(m)
    # wrappers first (SIGKILL, so the restart loop can't relaunch), then TERM the JVM
    assert [k[2] for k in kills[:3]] == list(gc.IBC_WRAPPERS)
    assert all(k[0] == '-KILL' for k in kills[:3])
    assert kills[3] == ['-TERM', '-f', gc.IBC_PROCESS]
    assert not any(c[:2] == ['launchctl', 'bootout'] for c in m.cmds)


def test_stop_escalates_when_jvm_ignores_term():
    m = Machine(running=True, port=True, jvm_survives_term=True)
    assert gc.stop(run=m.run, is_open=m.is_open, sleep=_sleep)['ok']
    assert _pkills(m)[-1] == ['-KILL', '-f', gc.IBC_PROCESS]


def test_stop_falls_back_when_bootout_leaves_the_jvm():
    m = Machine(loaded=True, running=True, port=True, bootout_kills=False)
    assert gc.stop(run=m.run, is_open=m.is_open, sleep=_sleep)['ok']
    assert ['-TERM', '-f', gc.IBC_PROCESS] in _pkills(m)


def test_stop_when_nothing_running_and_foreign_listener():
    m = Machine()
    res = gc.stop(run=m.run, is_open=m.is_open, sleep=_sleep)
    assert res['ok'] and res['method'] is None and 'not running' in res['message']
    m = Machine(port=True)                       # desktop app, not IBC
    res = gc.stop(run=m.run, is_open=m.is_open, sleep=_sleep)
    assert not res['ok'] and 'by hand' in res['message'] and not _pkills(m)


def test_start_prefers_launch_agent(tmp_path):
    plist, script = tmp_path / 'agent.plist', tmp_path / 'start.sh'
    plist.write_text('x'), script.write_text('x')
    m = Machine()
    res = gc.start(run=m.run, popen=m.popen, is_open=m.is_open, plist=plist, ibc_start=script)
    assert res['ok'] and res['method'] == 'launchd' and m.launched == ['bootstrap']
    m = Machine(loaded=True)                     # loaded but stopped → kickstart
    gc.start(run=m.run, popen=m.popen, is_open=m.is_open, plist=plist, ibc_start=script)
    assert m.launched == ['kickstart']


def test_start_falls_back_to_script_and_reports_missing(tmp_path):
    script = tmp_path / 'start.sh'
    script.write_text('x')
    m = Machine()
    res = gc.start(run=m.run, popen=m.popen, is_open=m.is_open,
                   plist=tmp_path / 'none.plist', ibc_start=script)
    assert res['method'] == 'script' and m.launched == [['/bin/bash', str(script), '-inline']]
    res = gc.start(run=m.run, popen=m.popen, is_open=m.is_open,
                   plist=tmp_path / 'none.plist', ibc_start=tmp_path / 'none.sh')
    assert not res['ok'] and 'ops/ibc/README.md' in res['message']


def test_start_is_a_no_op_when_running(tmp_path):
    m = Machine(running=True, port=True)
    res = gc.start(run=m.run, popen=m.popen, is_open=m.is_open,
                   plist=tmp_path / 'p', ibc_start=tmp_path / 's')
    assert res['ok'] and 'already running' in res['message'] and not m.launched


def test_wait_for_login_polls_until_ok():
    seq = iter([{'ok': False}, {'ok': False}, {'ok': True}])
    assert gc.wait_for_login(timeout=60, check=lambda: next(seq), sleep=_sleep)['ok']
    assert not gc.wait_for_login(timeout=0, check=lambda: {'ok': False}, sleep=_sleep)['ok']
