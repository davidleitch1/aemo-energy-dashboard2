"""Every web page prices half-hours through half_hour_prices.py."""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
import pytest

from aemo_dashboard.web import app as web
from aemo_dashboard.web import battery_tod, demand_tod

WEB = Path(web.__file__).parent
S, E = pd.Timestamp("2024-01-01 00:30"), pd.Timestamp("2024-04-01 00:30")

# Independent half-hour price: average whatever rows end in the half-hour.
HH = """(SELECT CASE WHEN extract(minute FROM settlementdate) IN (0, 30)
                     THEN settlementdate
                     WHEN extract(minute FROM settlementdate) < 30
                     THEN date_trunc('hour', settlementdate) + INTERVAL 30 MINUTE
                     ELSE date_trunc('hour', settlementdate) + INTERVAL 1 HOUR
                END AS ts, regionid, AVG(rrp) AS rrp
           FROM prices30 WHERE settlementdate > '2023-12-01'
            AND settlementdate <= '2024-05-01' GROUP BY 1, 2)"""


def test_no_page_reads_the_raw_half_hour_table():
    skip = {"half_hour_prices.py", "verify_band_revenue.py"}
    for f in WEB.glob("*.py"):
        if f.name not in skip:
            assert not re.search(r"(FROM|JOIN)\s+prices_?30(min)?\b", f.read_text()), f.name


def test_price_source_leaves_five_minute_tables_alone():
    assert web.price_source("prices5") == "prices5"
    assert web.price_source("prices_30min") == web.price_source("prices30") == web.PRICES_HALF_HOUR


def test_vwap_by_fuel():
    got = web._vwap_by_fuel_region(["SA1"], S, E).set_index("display_fuel")["vwap"]
    want = web.q(f"""SELECT SUM(g.mw * p.rrp) / SUM(g.mw) AS v FROM (
            SELECT settlementdate ts, SUM(total_generation_mw) mw
              FROM generation_by_fuel_30min WHERE region = 'SA1' AND fuel_type = 'Solar'
               AND settlementdate >= ? AND settlementdate < ? GROUP BY 1) g
          JOIN {HH} p ON p.ts = g.ts AND p.regionid = 'SA1' WHERE g.mw > 0""", [S, E])["v"][0]
    assert got["Solar"] == pytest.approx(want)


def test_price_bands():
    got = web._build_accurate_band_data(["SA1"], S, E).set_index("band")
    want = web.q(f"""SELECT COUNT(*) n, AVG(p.rrp) a FROM {HH} p
          JOIN demand30 d ON d.settlementdate = p.ts AND d.regionid = p.regionid
         WHERE p.regionid = 'SA1' AND p.rrp < 0 AND p.ts >= ? AND p.ts < ?""", [S, E]).iloc[0]
    assert got.loc["Below $0", "n"] == want["n"]
    assert got.loc["Below $0", "band_avg_price"] == pytest.approx(want["a"])


def test_time_of_day_pages():
    want = web.q(f"""SELECT strftime(ts, '%H:%M') slot, AVG(rrp) v FROM {HH}
         WHERE regionid = 'SA1' AND ts >= ? AND ts < ? GROUP BY 1""", [S, E]
                 ).set_index("slot")["v"]
    batt = battery_tod.load_profile("SA1", S, E).set_index("slot")["spot"]
    dem = demand_tod.load_components("SA1", S, E).set_index("slot")["price"]
    for slot in ("08:00", "18:30", "00:00"):
        assert batt[slot] == pytest.approx(want[slot])
        assert dem[slot] == pytest.approx(want[slot])
