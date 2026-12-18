"""Central logging setup (``utils/logs.py``) and the CLI's logging options."""
import logging

import pytest
from click.testing import CliRunner

from utils import logs


def _ours():
    return [h for h in logging.getLogger().handlers if getattr(h, logs._MARK, False)]


def test_resolve_level(monkeypatch):
    assert logs.resolve_level() == logging.INFO
    assert logs.resolve_level('warning') == logging.WARNING
    assert logs.resolve_level(10) == logging.DEBUG
    assert logs.resolve_level('ERROR', verbose=True) == logging.DEBUG
    monkeypatch.setenv('ROSMERTA_LOG_LEVEL', 'DEBUG')
    assert logs.resolve_level() == logging.DEBUG
    with pytest.raises(ValueError):
        logs.resolve_level('chatty')


def test_default_log_dir_follows_env(tmp_path, monkeypatch):
    monkeypatch.setenv('ROSMERTA_LOG_DIR', str(tmp_path))
    assert logs.default_log_dir() == tmp_path


def test_setup_writes_rotating_file_and_is_idempotent(tmp_path):
    path = logs.setup_logging(log_dir=tmp_path)
    assert path == tmp_path / logs.LOG_FILE
    logs.setup_logging(log_dir=tmp_path)
    assert len(_ours()) == 2                               # console + file, not doubled
    logging.getLogger('price_retrival.ib_api').info('Saved 14 1 hour bars')
    logging.getLogger('price_retrival.ib_api').debug('chunk detail')
    for h in _ours():
        h.flush()
    text = path.read_text()
    assert 'INFO    price_retrival.ib_api: Saved 14 1 hour bars' in text
    assert 'chunk detail' not in text                      # INFO by default


def test_verbose_logs_debug_to_file(tmp_path):
    path = logs.setup_logging(verbose=True, log_dir=tmp_path)
    logging.getLogger('workflows.x').debug('chunk detail')
    for h in _ours():
        h.flush()
    assert 'chunk detail' in path.read_text()


def test_file_keeps_info_when_console_is_quieter(tmp_path):
    path = logs.setup_logging(level='WARNING', log_dir=tmp_path)
    console = [h for h in _ours() if not hasattr(h, 'baseFilename')][0]
    assert console.level == logging.WARNING
    logging.getLogger('x').info('kept in the file')
    for h in _ours():
        h.flush()
    assert 'kept in the file' in path.read_text()


def test_ib_insync_held_at_warning(tmp_path):
    path = logs.setup_logging(verbose=True, log_dir=tmp_path)
    logging.getLogger('ib_insync.wrapper').info('updatePortfolio: account=U123')
    logging.getLogger('ib_insync.wrapper').error('Error 200: No security definition')
    for h in _ours():
        h.flush()
    text = path.read_text()
    assert 'U123' not in text and 'Error 200' in text


def test_unwritable_dir_falls_back_to_console(tmp_path):
    blocker = tmp_path / 'file'
    blocker.write_text('x')                                # a file where the dir should be
    assert logs.setup_logging(log_dir=blocker / 'logs') is None
    assert len(_ours()) == 1


def test_no_file(tmp_path):
    assert logs.setup_logging(log_file=False, log_dir=tmp_path) is None
    assert not (tmp_path / logs.LOG_FILE).exists()


# ---------------------------------------------------------------- CLI options
def test_cli_sets_up_logging(tmp_path, monkeypatch):
    from main import cli
    monkeypatch.setenv('ROSMERTA_LOG_DIR', str(tmp_path))
    res = CliRunner().invoke(cli, ['-v', 'check', '--help'])
    assert res.exit_code == 0, res.output
    assert (tmp_path / logs.LOG_FILE).exists()
    assert logging.getLogger().level == logging.DEBUG


def test_cli_rejects_unknown_level():
    from main import cli
    res = CliRunner().invoke(cli, ['--log-level', 'chatty', 'check', '--help'])
    assert res.exit_code == 2
    assert 'unknown log level' in res.output


def test_cli_no_log_file(tmp_path, monkeypatch):
    from main import cli
    monkeypatch.setenv('ROSMERTA_LOG_DIR', str(tmp_path))
    res = CliRunner().invoke(cli, ['--no-log-file', 'check', '--help'])
    assert res.exit_code == 0
    assert not (tmp_path / logs.LOG_FILE).exists()
