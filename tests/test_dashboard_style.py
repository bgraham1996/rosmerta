"""The dark theme must use the CSS variables the installed Dash reads.

Dash 4 renamed every component class, so the old ``.Select-control`` overrides
matched nothing and dropdowns showed pale text on white.
"""

import re
from pathlib import Path

import dash

import dashboards

CSS = (Path(dashboards.__file__).parent / 'assets' / 'style.css').read_text()


def test_every_dash_colour_variable_is_set():
    built_in = (Path(dash.__file__).parent / 'dcc').glob('*.js')
    used = {v for f in built_in for v in re.findall(r'var\((--Dash-(?:Fill|Stroke|Text|Shading)-[\w-]+)', f.read_text())}
    assert '--Dash-Fill-Inverse-Strong' in used
    ours = set(re.findall(r'^\s+(--Dash-[\w-]+):', CSS, re.M))
    assert used - ours == set()
