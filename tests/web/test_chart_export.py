"""The 'Download for article' chart button: script content and page wiring."""
from __future__ import annotations

from aemo_dashboard.web import chart_export
from aemo_dashboard.web.app import _render_shell


def test_script_wraps_newplot_and_exposes_export():
    js = chart_export.JS
    assert "P.newPlot=function" in js
    assert "window.itkExportFigure" in js
    assert "modeBarButtonsToAdd" in js


def test_export_is_transparent_high_res_with_byline():
    js = chart_export.JS
    assert "CLEAR='rgba(0,0,0,0)'" in js
    assert "layout.paper_bgcolor=CLEAR" in js
    assert "layout.plot_bgcolor=CLEAR" in js
    # 3x, but never wider than 2,400 px: WordPress downsizes anything over 2,560
    assert "MAX_PX=2400" in js and "Math.min(3,MAX_PX/w)" in js
    assert "Visualisation: ITK" in js


def test_map_charts_get_no_button():
    assert "scattermap" in chart_export.JS


def test_shell_loads_script_after_plotly():
    page = _render_shell("<p>x</p>")
    plotly_at = page.index("cdn.plot.ly/plotly-")
    export_at = page.index("window.itkExportFigure")
    assert export_at > plotly_at


def test_script_never_names_plotly_newplot():
    # Route tests count "Plotly.newPlot" to count charts on a page.
    assert "Plotly.newPlot" not in chart_export.JS
