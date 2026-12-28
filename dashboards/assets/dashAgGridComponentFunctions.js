/* AG Grid cell renderers, used by name: {"cellRenderer": "RangeRibbon"}.
   dash-ag-grid ignores a renderer passed as a string of code. */
var dagcomponentfuncs = (window.dashAgGridComponentFunctions =
    window.dashAgGridComponentFunctions || {});

/* A track from low to high with a marker at the current value.
   Parameters: low, high, current (field names), colours, and optionally median
   (a tick), format ("pct"), and percentile and years (for the tooltip). */
dagcomponentfuncs.RangeRibbon = function (props) {
    var h = React.createElement;
    var d = props.data || {}, c = props.colours;
    var lo = d[props.low], hi = d[props.high], cur = d[props.current];
    if (lo == null || hi == null || cur == null || hi <= lo) {
        return h('span', {style: {color: c.dim}}, '—');
    }
    var fmt = function (v) {
        return props.format === 'pct' ? (v * 100).toFixed(1) + '%' : v.toFixed(2);
    };
    var W = 240, H = 28, pad = 52, y = H / 2, x0 = pad, x1 = W - pad;
    var at = function (v) {
        return x0 + Math.max(0, Math.min(1, (v - lo) / (hi - lo))) * (x1 - x0);
    };
    var med = props.median ? d[props.median] : null;
    var tip = 'Now ' + fmt(cur);
    if (props.percentile && d[props.percentile] != null) {
        tip += ', percentile ' + Math.round(d[props.percentile] * 100) + ' of the last '
            + d[props.years] + ' years';
    }
    if (med != null) { tip += ' (median ' + fmt(med) + ')'; }
    var label = function (x, anchor, v) {
        return h('text', {x: x, y: y + 4, textAnchor: anchor, fontSize: 11, fill: c.label}, fmt(v));
    };
    return h('div', {title: tip, style: {height: '100%', display: 'flex', alignItems: 'center'}},
        h('svg', {width: '100%', height: H, viewBox: '0 0 ' + W + ' ' + H},
            label(x0 - 8, 'end', lo),
            label(x1 + 8, 'start', hi),
            h('line', {x1: x0, y1: y, x2: x1, y2: y, stroke: c.track, strokeWidth: 3,
                       strokeLinecap: 'round'}),
            med == null ? null : h('line', {x1: at(med), y1: y - 6, x2: at(med), y2: y + 6,
                                            stroke: c.dim, strokeWidth: 1.5}),
            h('circle', {cx: at(cur), cy: y, r: 5, fill: c.marker, stroke: c.edge,
                         strokeWidth: 1.5})));
};
