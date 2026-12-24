"""The Download button under tables: rules that need no browser, and page wiring."""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

from aemo_dashboard.web import app as web

JS = Path(web.__file__).parent / "table_export.js"
NODE = shutil.which("node") or "/usr/local/bin/node"


def js(expr: str):
    code = f"const T=require({json.dumps(str(JS))});process.stdout.write(JSON.stringify({expr}));"
    return json.loads(subprocess.run([NODE, "-e", code], capture_output=True, text=True,
                                     check=True).stdout)


def test_page_colours_are_dropped_and_data_colours_kept():
    paper = ["rgba(0, 0, 0, 0)", "rgb(255, 252, 240)", "rgb(242, 240, 229)", "rgb(247, 245, 232)",
             "rgb(230, 228, 217)", "rgb(255, 255, 255)"]
    data = ["rgb(32, 94, 166)", "rgb(188, 82, 21)", "rgb(255, 202, 187)", "rgb(221, 226, 178)"]
    assert js(f"{json.dumps(paper)}.map(T.isPaper)") == [True] * len(paper)
    assert js(f"{json.dumps(data)}.map(T.isPaper)") == [False] * len(data)


def test_size_limits():
    assert js("T.scaleFor(1300, 400)") * 1300 <= 2400.001
    assert js("T.scaleFor(400, 300)") == 3
    assert js("T.scaleFor(800, 12000)") * 12000 <= 16000.001


def test_name_and_byline():
    d = "new Date(2026,11,24,9,5)"
    assert js(f"T.fileName('Units out now · 31 units','/pasa/now',{d})") == \
        "itk_units_out_now_31_units_table_20261224_0905.png"
    assert js(f"T.fileName('','/pasa/now',{d})") == "itk_pasa_now_table_20261224_0905.png"
    assert js("T.byline('/futures')").startswith("Data: ASX")
    assert js("T.byline('/today')").startswith("Data: AEMO")


def test_shell_loads_it_and_the_chart_button_says_download():
    page = web._render_shell("<p>x</p>")
    assert "root.ItkTable = api" in page
    assert "title:'Download'" in page and "Download for article" not in page


def test_tabulator_draws_every_row_and_does_not_watch_itself():
    """Drawing only visible rows under a max height redrew without end on long tables."""
    js_ = web.PIVOT_TABULATOR_JS
    assert 'renderVertical: "basic"' in js_ and "autoResize: false" in js_
    assert 'addEventListener("resize"' in js_
