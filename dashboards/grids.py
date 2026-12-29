"""Shared AG Grid pieces: the dark theme, cell formatters and column helpers.

Three rules of ``dash-ag-grid`` 33+ that fail silently when broken:

- **Formatters are expressions** (``d3.format('.1%')(params.value)``). A
  ``function(params) {…}`` body is ignored and the raw number shows.
- **The theme is ``dashGridOptions['theme']``.** The old ``ag-theme-…-dark``
  class does nothing, which leaves a white table.
- **Cell renderers are names** of functions in
  ``assets/dashAgGridComponentFunctions.js``, never code in a string.

``tests/test_grids.py`` holds every view to all three.
"""
from __future__ import annotations

import dash_ag_grid as dag

from dashboards.theme import ACCENT, BORDER, SURFACE, SURFACE_ALT, TEXT, TEXT_DIM, TEXT_MUTED

THEME = {'function': f"themeAlpine.withParams({{backgroundColor: '{SURFACE}', "
                     f"foregroundColor: '{TEXT}', headerBackgroundColor: '{SURFACE_ALT}', "
                     f"borderColor: '{BORDER}', selectedRowBackgroundColor: '{BORDER}', "
                     f"headerFontSize: 12, cellHorizontalPadding: 10, browserColorScheme: 'dark'}})"}


#: ``rowSelection`` for "click a row to select it". The object form replaced
#: ``'single'`` in AG Grid 32; it adds a checkbox column and ignores clicks unless told not to.
SELECT_ROW = {'mode': 'singleRow', 'checkboxes': False, 'enableClickSelection': True}


# ── Formatters (expressions; a missing value shows —) ───────────────────
def _or_dash(expression: str) -> str:
    return f"params.value == null ? '—' : {expression}"


def number(spec: str, prefix: str = '', suffix: str = '', scale: str = '') -> str:
    """A d3 format, e.g. ``number('+.2f', suffix=' pp', scale=' * 100')``."""
    lead = f"'{prefix}' + " if prefix else ''
    tail = f" + '{suffix}'" if suffix else ''
    return _or_dash(f"{lead}d3.format('{spec}')(params.value{scale}){tail}")


INT, DEC1, DEC2 = number(',.0f'), number(',.1f'), number(',.2f')
DEC3, DEC4 = number(',.3f'), number(',.4f')
SIGNED2 = number('+,.2f')
PCT0, PCT1, PCT2 = number('.0%'), number('.1%'), number('.2%')
SIGNED_PCT1 = number('+.1%')
PP2 = number('+.2f', suffix=' pp', scale=' * 100')
RATIO = number('.2f', suffix='×')
SIGMA = number('+.1f', suffix='σ')
MONEY = number('$,.2f')
MONEY_BN = number('$,.1f', suffix='B', scale=' / 1e9')
RANK = number('.0f', prefix='#')
TEXT_OR_DASH = "params.value == null || params.value === '' ? '—' : params.value"


def _short(size: str, spec: str, unit: str) -> str:
    return (f"params.value >= {size} || params.value <= -{size} ? "
            f"d3.format('{spec}')(params.value / {size}) + '{unit}' : ")


#: $2.40B / $345.0M / $12.0K
MONEY_SHORT = _or_dash(_short('1e9', '$,.2f', 'B') + _short('1e6', '$,.1f', 'M')
                       + _short('1e3', '$,.1f', 'K') + "d3.format('$,.0f')(params.value)")


# ── Columns and grids ───────────────────────────────────────────────────
def num_col(field, header, formatter, width=110, **extra) -> dict:
    return {'field': field, 'headerName': header, 'width': width,
            'type': 'numericColumn', 'filter': 'agNumberColumnFilter',
            'valueFormatter': {'function': formatter}, **extra}


def flag_col(field, header, yes: str, no: str, **extra) -> dict:
    """A true/false column shown as words. AG Grid draws a checkbox unless its type
    detection is off."""
    return {'field': field, 'headerName': header, 'cellDataType': False,
            'valueFormatter': {'function': _or_dash(f"params.value ? '{yes}' : '{no}'")}, **extra}


def style_if(condition: str, colour: str) -> dict:
    return {'styleConditions': [{'condition': condition, 'style': {'color': colour}}]}


def ribbon(low: str, high: str, current: str, **extra) -> dict:
    """Column settings for a low–high track with a marker at ``current`` (field names)."""
    return {'cellRenderer': 'RangeRibbon', 'sortable': False, 'filter': False,
            'cellRendererParams': {
                'low': low, 'high': high, 'current': current, **extra,
                'colours': {'track': TEXT_DIM, 'dim': TEXT_MUTED, 'label': TEXT_MUTED,
                            'marker': ACCENT, 'edge': SURFACE_ALT}}}


def make_grid(cid, columns: list, height: str, row_id: str | None = None,
              row_height: int = 34, **options) -> dag.AgGrid:
    """A themed grid. ``row_id`` is a JS expression; ``options`` go to ``dashGridOptions``."""
    extra = {'getRowId': row_id} if row_id else {}
    return dag.AgGrid(
        id=cid, columnDefs=columns, rowData=[],
        defaultColDef={'resizable': True, 'sortable': True,
                       'wrapHeaderText': True, 'autoHeaderHeight': True},
        dashGridOptions={'theme': THEME, 'rowHeight': row_height, 'headerHeight': 36,
                         'animateRows': False, 'tooltipShowDelay': 300,
                         'suppressCellFocus': True, **options},
        style={'height': height, 'width': '100%'}, **extra)
