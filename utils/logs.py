"""One place that configures logging for rosmerta.

Modules only ever do ``logger = logging.getLogger(__name__)``; nothing but an
entry point (the CLI in ``main.py``, or a module's ``__main__`` block) calls
``setup_logging``. It configures the root logger with:

- a **console** handler on stderr at the chosen level (``INFO`` by default;
  ``rosmerta -v`` or ``ROSMERTA_LOG_LEVEL=DEBUG`` for more);
- a **rotating file**, ``rosmerta.log`` in the log directory (5 files × 5 MB),
  at that level or ``INFO``, whichever is more detailed. The directory is
  ``ROSMERTA_LOG_DIR`` or ``~/Library/Logs/rosmerta``, the same place as the
  scheduled refresh's ``refresh.jsonl``. If it can't be created, logging
  carries on with the console only;
- ``ib_insync`` turned down to ``WARNING`` (``QUIET_LOGGERS``): at ``INFO`` it
  logs every portfolio, position and execution update, account ids included.

Calling it again replaces the handlers it added before, so it's safe to call
more than once (tests, notebooks).
"""
from __future__ import annotations

import logging
import os
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional

#: Line format for both handlers.
LOG_FORMAT = '%(asctime)s %(levelname)-7s %(name)s: %(message)s'
DATE_FORMAT = '%Y-%m-%d %H:%M:%S'
LOG_FILE = 'rosmerta.log'
MAX_BYTES = 5 * 1024 * 1024
BACKUP_COUNT = 5
DEFAULT_LEVEL = 'INFO'
#: Third-party loggers held at WARNING whatever the chosen level. ib_insync
#: logs account updates (with account ids) at INFO: ~2,100 lines per refresh
#: run on 2026-12-14. Its warnings and errors still show.
QUIET_LOGGERS = ('ib_insync',)

#: Marks the handlers this module added, so a second call can replace them.
_MARK = '_rosmerta_handler'


def default_log_dir() -> Path:
    """``ROSMERTA_LOG_DIR``, else ``~/Library/Logs/rosmerta``."""
    return Path(os.environ.get('ROSMERTA_LOG_DIR', Path.home() / 'Library' / 'Logs' / 'rosmerta'))


def resolve_level(level=None, verbose: bool = False) -> int:
    """The numeric level: ``verbose`` → DEBUG, else ``level`` (name or number),
    else ``ROSMERTA_LOG_LEVEL``, else INFO. Unknown names raise ValueError."""
    if verbose:
        return logging.DEBUG
    value = level if level is not None else os.environ.get('ROSMERTA_LOG_LEVEL', DEFAULT_LEVEL)
    if isinstance(value, int):
        return value
    number = logging.getLevelName(str(value).strip().upper())
    if not isinstance(number, int):
        raise ValueError(f'unknown log level {value!r}')
    return number


def quiet_loggers(level: int = logging.WARNING) -> None:
    """Hold the ``QUIET_LOGGERS`` at ``level``."""
    for name in QUIET_LOGGERS:
        logging.getLogger(name).setLevel(level)


def setup_logging(level=None, verbose: bool = False, console: bool = True,
                  log_file: bool = True, log_dir: Optional[Path] = None) -> Optional[Path]:
    """Configure the root logger (see the module doc).

    Returns the log file's path, or None when there is no file handler.
    """
    number = resolve_level(level, verbose)
    root = logging.getLogger()
    for h in [h for h in root.handlers if getattr(h, _MARK, False)]:
        root.removeHandler(h)
        h.close()
    formatter = logging.Formatter(LOG_FORMAT, DATE_FORMAT)
    file_level = min(number, logging.INFO)
    root.setLevel(file_level if log_file else number)

    if console:
        ch = logging.StreamHandler()
        ch.setLevel(number)
        ch.setFormatter(formatter)
        setattr(ch, _MARK, True)
        root.addHandler(ch)

    path = None
    if log_file:
        directory = Path(log_dir) if log_dir is not None else default_log_dir()
        try:
            directory.mkdir(parents=True, exist_ok=True)
            fh = RotatingFileHandler(directory / LOG_FILE, maxBytes=MAX_BYTES,
                                     backupCount=BACKUP_COUNT, encoding='utf-8')
        except OSError as exc:
            logging.getLogger(__name__).warning(
                'no log file (%s); logging to the console only', exc)
        else:
            fh.setLevel(file_level)
            fh.setFormatter(formatter)
            setattr(fh, _MARK, True)
            root.addHandler(fh)
            path = directory / LOG_FILE
    quiet_loggers()
    return path
