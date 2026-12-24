"""Year-on-year Prices subtab: pure arithmetic, windows and routes (live DB)."""
from __future__ import annotations

import re

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from aemo_dashboard.web import price_yoy
from aemo_dashboard.web.app import app

X = [round(0.5 * i, 1) for i in range(1, 49)]


def _frame(**kw):
    base = dict(op=20000.0, roof=4000.0, chg=300.0, pump=100.0, dis=400.0, wind=3000.0,
                solar=5000.0, coal=12000.0, gas=1500.0, hydro=1000.0)
    base.update(kw)
    return pd.DataFrame({k: [v] * 48 for k, v in base.items()},
                        index=pd.Index(X, name="x"))


def test_block_slots_counts_and_edges():
    assert len(price_yoy.block_slots("all")) == 48
    o = price_yoy.block_slots("overnight")
    assert len(o) == 16
    assert 22.5 in o and 24.0 in o and 0.5 in o and 6.0 in o
    assert 6.5 not in o and 22.0 not in o
    s = price_yoy.block_slots("solar")
    assert len(s) == 16 and min(s) == 9.5 and max(s) == 17.0
    e = price_yoy.block_slots("evening")
    assert len(e) == 10 and min(e) == 17.5 and max(e) == 22.0
    assert len(price_yoy.block_slots("morning")) == 6


def test_need_and_met_sums():
    cur = _frame(op=21000, roof=4600, chg=350, pump=90, wind=2000,
                 solar=5500, coal=13000, gas=1200, hydro=1100, dis=500)
    pri = _frame()
    r = price_yoy.need_and_met(cur, pri, "all", "NSW1")
    assert sum(v for _, v in r["need"]) == pytest.approx(r["total"])
    assert sum(v for _, v in r["met"]) == pytest.approx(r["total"])
    d = dict(r["need"])
    # Demand is operational demand plus rooftop output; rooftop is then
    # taken off as its own bar, so the total is unchanged by the split.
    assert d["Demand"] == pytest.approx(1000 + 600)
    assert d["More rooftop solar"] == pytest.approx(-600)
    assert [k for k, _ in r["need"]][-1] == "More rooftop solar"
    assert d["Less wind"] == pytest.approx(1000)       # wind fell 1000
    assert d["More utility solar"] == pytest.approx(-500)   # solar rose 500
    assert "Less utility solar" not in d and "More wind" not in d
    assert r["total"] == pytest.approx(1000 + 50 - 10 + 1000 - 500)
    m = dict(r["met"])
    assert m["Coal"] == 1000 and m["Gas"] == -300 and m["Hydro"] == 100
    assert m["Battery discharge"] == 100


def test_need_and_met_balancing_label_and_block():
    cur, pri = _frame(op=21000), _frame()
    assert price_yoy.need_and_met(cur, pri, "all", "NEM")["met"][-1][0] == "Other"
    assert price_yoy.need_and_met(cur, pri, "all", "SA1")["met"][-1][0] \
        == "Net imports and other"
    # only the solar-block slots differ
    cur2 = cur.copy()
    cur2.loc[~cur2.index.isin(price_yoy.block_slots("solar")), "op"] = 20000.0
    r = price_yoy.need_and_met(cur2, pri, "solar", "NEM")
    assert dict(r["need"])["Demand"] == pytest.approx(1000)


def test_default_fuel():
    assert price_yoy.default_fuel("SA1") == "gas"
    assert price_yoy.default_fuel("TAS1") == "hydro"
    assert price_yoy.default_fuel("NEM") == "coal"
    assert price_yoy.default_fuel("NSW1") == "coal"


def test_qtd_window():
    now = pd.Timestamp("2026-12-05 12:30")
    (s, e), (ps, pe), _ = price_yoy.windows("qtd", now)
    assert s == pd.Timestamp("2026-10-01") and e == now
    assert ps == s - pd.Timedelta(weeks=52) and pe == e - pd.Timedelta(weeks=52)
    (s, _), _, _ = price_yoy.windows("qtd", pd.Timestamp("2026-02-10"))
    assert s == pd.Timestamp("2026-01-01")


def test_nem_weighting():
    p = pd.DataFrame({"NSW1": [100.0], "VIC1": [0.0]})
    w = pd.DataFrame({"NSW1": [3.0], "VIC1": [1.0]})
    assert price_yoy.weighted(p, w).iloc[0] == pytest.approx(75.0)


@pytest.fixture(scope="module")
def client():
    return TestClient(app)


SUBS = ("analysis", "bands", "compare", "yoy")


def _subnav(text, active):
    for s in SUBS:
        assert f'href="/prices/{s}"' in text
    assert f'class="subtab-link active" href="/prices/{active}"' in text


def test_yoy_default(client):
    r = client.get("/prices/yoy")
    assert r.status_code == 200
    _subnav(r.text, "yoy")
    assert r.text.count("Plotly.newPlot") == 3
    assert 'class="pyoy"' in r.text
    for lbl in ("Region", "Range", "Time of day", "Offers from"):
        assert f'class="pill-bar-label">{lbl}<' in r.text
    assert "Coal capacity offered by price band" in r.text


def test_yoy_sa_gas(client):
    r = client.get("/prices/yoy?region=SA1")
    assert r.status_code == 200
    assert "Gas capacity offered by price band" in r.text


def test_yoy_qtd_solar(client):
    r = client.get("/prices/yoy?region=NSW1&range=qtd&block=solar")
    assert r.status_code == 200
    assert r.text.count("Plotly.newPlot") == 3


def test_yoy_invalid_falls_back(client):
    r = client.get("/prices/yoy?region=XX&range=zz&block=qq&fuel=ww")
    assert r.status_code == 200
    assert re.search(r'class="pill active"[^>]*hx-get="[^"]*region=NEM', r.text)


@pytest.mark.parametrize("sub", ["analysis", "bands", "compare"])
def test_other_prices_subtabs(client, sub):
    r = client.get(f"/prices/{sub}")
    assert r.status_code == 200
    assert 'href="/prices/yoy' in r.text


def test_custom_window():
    now = pd.Timestamp("2026-12-05 12:30")
    (s, e), (ps, pe), _ = price_yoy.windows("custom", now, "2026-10-01",
                                            "2026-12-03")
    assert s == pd.Timestamp("2026-10-01") and e == pd.Timestamp("2026-12-04")
    wk = pd.Timedelta(weeks=52)
    assert ps == s - wk and pe == e - wk
    # capped at now
    (s, e), _, _ = price_yoy.windows("custom", now, "2026-12-01", "2026-12-05")
    assert e == now


@pytest.mark.parametrize("start,end", [
    (None, None), ("2026-10-01", None), ("junk", "2026-10-02"),
    ("2026-10-05", "2026-10-01"), ("2025-01-01", "2026-12-01"),
    ("2027-01-01", "2027-01-05")])
def test_custom_window_falls_back(start, end):
    now = pd.Timestamp("2026-12-05 12:30")
    assert price_yoy.custom_window(start, end, now) is None
    (s, e), _, label = price_yoy.windows("custom", now, start, end)
    assert s == now - pd.Timedelta(days=30) and e == now


def test_yoy_custom_route(client):
    r = client.get("/prices/yoy?range=custom&start=2026-10-01&end=2026-11-30"
                   "&region=NSW1")
    assert r.status_code == 200
    assert r.text.count("Plotly.newPlot") == 3
    assert "1 Oct" in r.text
    assert re.search(r'class="pill active"[^>]*hx-get="[^"]*range=custom', r.text)
    assert "start=2026-10-01" in r.text      # carried by block/fuel pills


def test_yoy_custom_invalid_falls_back(client):
    r = client.get("/prices/yoy?range=custom&start=2026-11-30&end=2026-10-01")
    assert r.status_code == 200
    assert re.search(r'class="pill active"[^>]*hx-get="[^"]*range=30d', r.text)


def test_evening_peak_redirects(client):
    r = client.get("/evening-peak", follow_redirects=False)
    assert r.status_code == 307
    assert r.headers["location"] == "/prices/yoy?block=evening"
    r = client.get("/evening-peak?region=NSW1", follow_redirects=False)
    assert r.headers["location"] == "/prices/yoy?block=evening&region=NSW1"
    r = client.get("/evening-peak?region=XX", follow_redirects=False)
    assert r.headers["location"] == "/prices/yoy?block=evening"
    r = client.get("/evening-peak", headers={"HX-Request": "true"})
    assert r.status_code == 200 and "pyoy" in r.text


def test_evening_peak_tab_removed(client):
    assert 'href="/evening-peak"' not in client.get("/prices").text


def test_price_figure_legend_carries_the_averages():
    ser = pd.Series([50.0] * 48, index=pd.Index(X, name="x"))
    fig = price_yoy.price_figure(ser, ser, "all", "t", avgs=(103.94, 66.1))
    names = [t.name for t in fig.data]
    assert names == ["This period, average $104", "A year earlier, average $66"]
    assert fig.layout.legend.font.size == 15
    # without averages (or with a missing one) the plain labels are kept
    plain = price_yoy.price_figure(ser, ser, "all", "t")
    assert [t.name for t in plain.data] == ["This period", "A year earlier"]
    nan = price_yoy.price_figure(ser, ser, "all", "t", avgs=(float("nan"), 66.1))
    assert [t.name for t in nan.data] == ["This period", "A year earlier, average $66"]


def test_two_visitors_at_once():
    """Two requests in one worker share DuckDB's cached database, so the second
    ATTACH used to fail and the page returned a 500."""
    from concurrent.futures import ThreadPoolExecutor

    import duckdb
    e = pd.Timestamp.now().normalize() - pd.Timedelta(days=2)
    s = e - pd.Timedelta(days=1)
    want = price_yoy._offers_one("SA1", "gas", "evening", s, e)
    assert want
    # a connection left open keeps the attached database alive between calls
    with duckdb.connect(price_yoy.BIDS_DB, read_only=True), ThreadPoolExecutor(6) as ex:
        got = list(ex.map(lambda _: price_yoy._offers_one("SA1", "gas", "evening", s, e),
                          range(12)))
    assert all(g == pytest.approx(want) for g in got)
