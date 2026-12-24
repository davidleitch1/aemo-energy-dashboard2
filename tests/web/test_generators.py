"""Generators tab: browser-side pivot (through node), half-hour prices, route."""
from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from urllib.parse import parse_qs

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from aemo_dashboard.web import app as web

JS = Path(web.__file__).parent / "generators_pivot.js"
NODE = shutil.which("node") or "/usr/local/bin/node"


def js(expr: str, **data):
    """Evaluate `expr` in node with G = the module and D = the data."""
    code = (f"const G=require({json.dumps(str(JS))});"
            "const D=JSON.parse(require('fs').readFileSync(0,'utf8'));"
            f"process.stdout.write(JSON.stringify({expr}));")
    out = subprocess.run([NODE, "-e", code], input=json.dumps(data),
                         capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


@pytest.fixture(scope="module")
def client():
    return TestClient(web.app)


def page_data(text: str) -> dict:
    return json.loads(re.search(r"GenPivot\.mount\((.*?)\);</script>", text).group(1))


# ── Selection rules ────────────────────────────────────────────────────────

OPTS = ["Coal", "Gas", "Wind"]


def test_first_click_selects_only_that_fuel_then_adds():
    assert js("G.toggleFilter([], 'Wind', D.o)", o=OPTS) == ["Wind"]
    assert js("G.toggleFilter(['Wind'], 'Coal', D.o)", o=OPTS) == ["Coal", "Wind"]


def test_removing_last_or_choosing_every_option_is_all():
    assert js("G.toggleFilter(['Wind'], 'Wind', D.o)", o=OPTS) == []
    assert js("G.toggleFilter(['Coal','Gas'], 'Wind', D.o)", o=OPTS) == []
    assert js("G.toggleFilter(['Coal'], '', D.o)", o=OPTS) == []


def test_last_column_stays_on():
    assert js("G.toggleColumn(['gwh'], 'gwh', ['gwh','rev'])") == ["gwh"]


def test_group_slots_drop_blanks_and_repeats():
    assert js("G.setGroup(['fuel','region'], 0, 'region')") == ["region"]
    assert js("G.setGroup(['fuel','region'], 1, '')") == ["fuel"]
    assert js("G.setGroup(['fuel'], 1, 'owner')") == ["fuel", "owner"]


def test_url_keeps_an_emptied_group_slot(client):
    st = {"groups": ["fuel"], "cols": ["gwh"], "range": "7d",
          "region": ["SA1"], "fuel": [], "start": "", "end": ""}
    p = js("G.urlParams(D.s)", s=st)
    assert p["g2"] == "" and p["region"] == "SA1" and "fuel" not in p
    r = client.get("/generators", params=p)
    assert page_data(r.text)["state"] == st


# ── Totals against an independent pandas calculation ───────────────────────

@pytest.mark.parametrize("groups", [["fuel", "region"], ["owner"],
                                    ["region", "owner", "fuel"]])
@pytest.mark.parametrize("flt", [{}, {"region": ["SA1"], "fuel": ["Wind"]}])
def test_tree_totals_match_pandas(client, groups, flt):
    d = page_data(client.get("/generators?range=30d").text)
    state = {"region": flt.get("region", []), "fuel": flt.get("fuel", [])}
    tree = js("G.buildTree(G.filterUnits(D.u, D.s), D.g, D.h)",
              u=d["units"], s=state, g=groups, h=d["hours"])
    df = pd.DataFrame(d["units"])
    for k, v in flt.items():
        df = df[df[k].isin(v)]
    dims = groups + ["station", "duid"]
    seen = {}

    def walk(nodes, depth):
        gwh = [n["gen_gwh"] for n in nodes]
        assert gwh == sorted(gwh, reverse=True)
        for n in nodes:
            seen[tuple(n["ctx"][k] for k in dims[:depth])] = n
            walk(n.get("_children", []), depth + 1)
    walk(tree, 1)

    count = 0
    for depth in range(1, len(dims) + 1):
        g = df.groupby(dims[:depth]).agg(mwh=("mwh", "sum"), rev=("rev", "sum"),
                                         cap=("cap", "sum"), n=("duid", "size"))
        for key, r in g.iterrows():
            n = seen[key if isinstance(key, tuple) else (key,)]
            count += 1
            assert n["gen_gwh"] == pytest.approx(r.mwh / 1e3, abs=1e-9)
            assert n["rev_m"] == pytest.approx(r.rev / 1e6, abs=1e-9)
            assert n["cap_mw"] == pytest.approx(r["cap"], abs=1e-6)
            assert n["n_items"] == r.n
            if r.mwh > 0:
                assert n["price"] == pytest.approx(r.rev / r.mwh)
            else:
                assert n["price"] is None
            if r["cap"] > 0:
                assert n["util"] == pytest.approx(
                    r.mwh / (r["cap"] * d["hours"]) * 100)
    assert count == len(seen) > 0


# ── Half-hour prices ───────────────────────────────────────────────────────

def test_half_hour_prices_average_only_the_five_minute_window():
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_30min(settlementdate TIMESTAMP, regionid TEXT, rrp DOUBLE)")
    rows = [("2021-10-01 00:00", 50), ("2024-07-01 05:00", 70),
            ("2025-09-05 13:55", 1), ("2025-09-05 14:00", 90)]
    rows += [(f"2021-10-01 00:{m:02d}", v) for m, v in
             zip((5, 10, 15, 20, 25, 30), (0, 0, 0, 0, 0, 600))]
    rows += [(f"2024-07-01 04:{m:02d}", 10 + m) for m in (5, 10, 15, 20, 25, 30)]
    con.executemany("INSERT INTO prices_30min VALUES (?, 'SA1', ?)", rows)
    got = {str(t): v for t, v in con.execute(
        f"SELECT settlementdate, rrp FROM {web.PRICES_HALF_HOUR}").fetchall()}
    assert got["2021-10-01 00:00:00"] == 50
    assert got["2021-10-01 00:30:00"] == 100
    assert got["2024-07-01 04:30:00"] == 27.5
    assert got["2024-07-01 05:00:00"] == 70
    assert got["2025-09-05 14:00:00"] == 90


def test_live_half_hour_prices_match_plain_average_for_2023():
    n, worst = web.q(f"""
        WITH a AS (SELECT time_bucket(INTERVAL 30 MINUTE, settlementdate - INTERVAL 1 SECOND)
                          + INTERVAL 30 MINUTE AS t, regionid, AVG(rrp) AS v
                     FROM prices30 WHERE settlementdate > '2023-01-01'
                      AND settlementdate <= '2024-01-01' GROUP BY 1, 2)
        SELECT COUNT(*) AS n, MAX(ABS(a.v - p.rrp)) AS worst
          FROM a JOIN {web.PRICES_HALF_HOUR} p
            ON p.settlementdate = a.t AND p.regionid = a.regionid""").iloc[0]
    assert n == 365 * 48 * 5
    assert worst < 1e-9


def test_station_page_matches_generators_row_over_the_affected_window():
    s, e = pd.Timestamp("2023-01-01"), pd.Timestamp("2024-01-01")
    df = web._pivot_query(s, e).set_index("duid")
    for duid in ("BW01", "HDWF1"):
        r = df.loc[duid]
        st = web._station_stats([duid], [r.region], False, r.effective_cap_mw,
                                s, e, "generation_30min", "prices_30min")
        assert st["rev_m"] == pytest.approx(r.revenue / 1e6)
        assert st["gen_gwh"] == pytest.approx(r.gen_mwh / 1e3)


# ── Route ──────────────────────────────────────────────────────────────────

def test_only_range_pills_call_the_server(client):
    t = client.get("/generators?range=7d", headers={"HX-Request": "true"}).text
    for url in re.findall(r'hx-get="([^"]*)"', t):
        assert list(parse_qs(url.split("?")[1])) == ["range"]
    assert t.count("hx-get=") == 7
    assert 'hx-sync="this:replace"' in t


def test_url_selection_is_lit_and_all_units_are_still_sent(client):
    t = client.get("/generators?range=7d&region=SA1&fuel=Wind").text
    assert 'class="pill active" data-gen="region" data-val="SA1"' in t
    assert 'class="pill active" data-gen="fuel" data-val="Wind"' in t
    d = page_data(t)
    assert d["state"]["region"] == ["SA1"] and d["state"]["fuel"] == ["Wind"]
    assert len({u["region"] for u in d["units"]}) == 5


def test_old_bookmark_listing_every_option_means_all(client):
    t = client.get("/generators?range=7d&region=NSW1,QLD1,SA1,TAS1,VIC1").text
    assert page_data(t)["state"]["region"] == []


def test_parameters_cannot_close_the_script(client):
    t = client.get("/generators", params={
        "range": "custom", "start": "2026-01-01", "end": "2026-01-02",
        "fuel": "</script><b>"}).text
    assert "</script><b>" not in t


def test_shell_loads_the_module_before_the_body():
    page = web._render_shell("<p>BODY</p>")
    assert page.index("root.GenPivot = api") < page.index("<p>BODY</p>")


def test_back_button_restore_gets_the_full_page(client):
    h = {"HX-Request": "true"}
    assert 'class="tab-nav"' not in client.get("/generators?range=7d", headers=h).text
    h["HX-History-Restore-Request"] = "true"
    assert 'class="tab-nav"' in client.get("/generators?range=7d", headers=h).text


def test_picked_groups_open_down_to_stations(client):
    d = page_data(client.get("/generators?range=7d").text)

    def auto(region, fuel, groups=("fuel", "region")):
        st = {"region": region, "fuel": fuel}
        tree = js("G.buildTree(G.filterUnits(D.u, D.s), D.g, D.h, D.s)",
                  u=d["units"], s=st, g=list(groups), h=d["hours"])
        out = {}

        def walk(nodes, path):
            for n in nodes:
                out[path + (n["label"],)] = n["_auto"]
                walk(n.get("_children", []), path + (n["label"],))
        walk(tree, ())
        return out

    a = auto(["NSW1"], ["Coal"])
    assert a[("Coal",)] and a[("Coal", "NSW1")]
    stations = [k for k in a if len(k) == 3]
    assert ("Coal", "NSW1", "Bayswater") in stations and len(stations) > 3
    assert not any(a[k] for k in stations)          # DUIDs stay one click away
    a = auto([], ["Coal"])
    assert a[("Coal",)] and not a[("Coal", "NSW1")]
    a = auto([], [])
    assert not a[("Coal",)] and not a[("Wind",)]
