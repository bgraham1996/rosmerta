"""Every callback id exists in the shell or in some view.

``suppress_callback_exceptions`` stops the browser reporting ids that belong to
views that aren't open, but it would hide a misspelt id as well.
"""
import re

import pytest

from dashboards.app import create_app
from dashboards.registry import get_registered_views


@pytest.fixture
def app(monkeypatch):
    def refuse(*a, **kw):
        raise ConnectionError('no database in tests')
    monkeypatch.setattr('psycopg2.connect', refuse)
    return create_app()


def _known_ids(app):
    layouts = [app.layout] + [cls().layout() for cls in get_registered_views().values()]
    return {c.id for layout in layouts for c in layout._traverse()
            if getattr(c, 'id', None) is not None}


def _callback_ids(app):
    # The list is what the browser gets; outputs look like "a.x" or "..a.x...b.y..".
    for cb in app._callback_list:
        for dep in cb['inputs'] + cb['state']:
            yield dep['id']
        for out in re.split(r'\.{3}', cb['output'].strip('.')):
            yield out.rsplit('.', 1)[0]


def test_views_that_are_not_open_do_not_raise_browser_errors(app):
    assert app.config.suppress_callback_exceptions is True


def test_every_callback_id_exists_in_some_view(app):
    ids = set(_callback_ids(app))
    assert len(ids) > 50
    assert ids - _known_ids(app) == set()
