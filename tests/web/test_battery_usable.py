"""Batteries use measured usable capacity from battery_capacity_monthly.

Fleet rows count only 30-min intervals before the first measured month or in
months with a usable_mwh; commissioning months are left out. Trend cycles use
each month's usable_mwh.
"""
from __future__ import annotations

import duckdb
import numpy as np
import pandas as pd
import pytest

from aemo_dashboard.web import app as appmod

S, E = pd.Timestamp("2026-01-01"), pd.Timestamp("2026-06-01")


def _build(path, with_monthly=True):
    con = duckdb.connect(str(path))
    con.execute("CREATE TABLE generation_30min (settlementdate TIMESTAMP, duid VARCHAR, scadavalue DOUBLE)")
    con.execute("CREATE TABLE prices_30min (settlementdate TIMESTAMP, regionid VARCHAR, rrp DOUBLE)")
    con.execute('CREATE TABLE duid_mapping (region VARCHAR, owner VARCHAR, "site name" VARCHAR, duid VARCHAR, capacity_mw DOUBLE, storage_mwh DOUBLE, fuel VARCHAR)')
    con.execute("INSERT INTO duid_mapping VALUES ('NSW1','Own','Site A','B1',100,400,'Battery Storage'),"
                "('NSW1','Own2','Site B','B2',50,100,'Battery Storage')")
    # One discharging interval (10 MW -> 5 MWh at $100) mid-month, Jan..Apr, for B1;
    # B2 has intervals in Feb and Mar only.
    rows = []
    for m in ("2026-01-15", "2026-02-15", "2026-03-15", "2026-04-15"):
        rows.append((f"{m} 12:00:00", "B1", 10.0))
    for m in ("2026-02-15", "2026-03-15"):
        rows.append((f"{m} 12:00:00", "B2", 10.0))
    for ts in sorted({r[0] for r in rows}):
        con.execute("INSERT INTO prices_30min VALUES (?,?,?)", [ts, "NSW1", 100.0])
    for ts, d, v in rows:
        con.execute("INSERT INTO generation_30min VALUES (?,?,?)", [ts, d, v])
    if with_monthly:
        con.execute("""CREATE TABLE battery_capacity_monthly (duid VARCHAR, month DATE, status VARCHAR,
            usable_mw DOUBLE, usable_mwh DOUBLE)""")
        con.execute("""INSERT INTO battery_capacity_monthly VALUES
          ('B1','2026-02-01','operating',100,200),
          ('B1','2026-03-01','operating',100,400),
          ('B1','2026-04-01','commissioning',50,NULL),
          ('B2','2026-02-01','commissioning',20,NULL),
          ('B2','2026-03-01','commissioning',20,NULL)""")
    con.close()


@pytest.fixture
def db(tmp_path, monkeypatch):
    p = tmp_path / "t.duckdb"
    _build(p)
    monkeypatch.setattr(appmod, "DB_PATH", str(p))
    return p


@pytest.fixture
def db_nomonthly(tmp_path, monkeypatch):
    p = tmp_path / "t2.duckdb"
    _build(p, with_monthly=False)
    monkeypatch.setattr(appmod, "DB_PATH", str(p))
    return p


def test_commissioning_excluded_and_storage_hours_monthly(db):
    df = appmod._battery_query(S, E, ["NSW1"])
    assert list(df["duid"]) == ["B1"]          # B2 only commissioning: dropped
    r = df.iloc[0]
    assert r["discharge_mwh"] == 15.0           # Jan, Feb, Mar; Apr excluded
    assert r["n_intervals"] == 3
    # Jan uses duid_mapping 400, Feb 200, Mar 400 -> (400+200+400)*0.5
    assert r["storage_mwh_h"] == 500.0
    assert df.attrs["n_commissioning"] == 1


def test_two_months_use_each_months_value(db):
    df = appmod._battery_query(pd.Timestamp("2026-02-01"), pd.Timestamp("2026-04-01"), ["NSW1"])
    assert df.iloc[0]["storage_mwh_h"] == (200 + 400) * 0.5


def test_before_first_month_uses_duid_mapping(db):
    df = appmod._battery_query(S, pd.Timestamp("2026-02-01"), ["NSW1"])
    assert df.iloc[0]["storage_mwh_h"] == 400 * 0.5
    assert df.iloc[0]["discharge_mwh"] == 5.0


def test_agg_node_uses_storage_mwh_h():
    rows = pd.DataFrame({"duid": ["B1"], "capacity_mw": [100.0], "storage_mwh": [400.0],
                         "discharge_mwh": [15.0], "charge_mwh": [0.0],
                         "discharge_rev": [1500.0], "charge_cost": [0.0],
                         "n_intervals": [3], "storage_mwh_h": [500.0]})
    node = appmod._battery_agg_node(rows, 24.0 * 150, "B1", "duid", {})
    assert node["util"] == round(15.0 / (500.0 / 24.0) * 100)


def test_table_absent_matches_current_behaviour(db_nomonthly):
    df = appmod._battery_query(S, E, ["NSW1"])
    assert sorted(df["duid"]) == ["B1", "B2"]
    assert "storage_mwh_h" not in df.columns
    b1 = df[df.duid == "B1"].iloc[0]
    assert b1["discharge_mwh"] == 20.0 and b1["n_intervals"] == 4
    html = appmod._batteries_content(["region"], ["NSW1"], "custom", "2026-01-01", "2026-06-01",
                                     "spread_yr", "20")
    assert "commissioning units" not in html
    assert "MWh usable storage" in html


def test_subtitle_counts_commissioning_units_and_note(db):
    html = appmod._batteries_content(["region"], ["NSW1"], "custom", "2026-01-01", "2026-06-01",
                                     "spread_yr", "20")
    assert "1 commissioning units not counted" in html
    assert "MWh usable storage" in html
    assert "total storage" not in html
    assert "Usable MW and MWh are measured monthly from AEMO dispatch data" in html


def test_trend_cycles_use_monthly_denominator(db):
    raw = pd.DataFrame({"day": pd.to_datetime(["2026-02-15", "2026-03-15", "2026-04-15"]),
                        "disch_mwh": [5.0, 5.0, 5.0], "chrg_mwh": [0.0] * 3,
                        "disch_rev": [500.0] * 3, "chrg_cost": [0.0] * 3, "n_rows": [1] * 3})
    raw = appmod._battery_trend_add_usable(raw, ["B1"])
    out = appmod._battery_trend_compute(raw, 2400.0)
    assert out["cycles"].iloc[0] == pytest.approx(5 / 200)
    assert out["cycles"].iloc[1] == pytest.approx(5 / 400)
    assert np.isnan(out["cycles"].iloc[2])          # commissioning month


def test_trend_without_usable_column_unchanged():
    raw = pd.DataFrame({"day": pd.to_datetime(["2026-02-15"]), "disch_mwh": [24.0],
                        "chrg_mwh": [0.0], "disch_rev": [1.0], "chrg_cost": [0.0], "n_rows": [1]})
    out = appmod._battery_trend_compute(raw, 240.0)
    assert out["cycles"].iloc[0] == pytest.approx(0.1)


def test_labels_changed():
    src = open(appmod.__file__).read()
    assert 'title: "Usable MWh"' in src
    assert '"Usable MWh",      _fmt' in src
    assert 'cap_usable: {title: "Usable MW"' in src
    assert 'Storage MWh' not in src


@pytest.fixture
def db_unmeasured(tmp_path, monkeypatch):
    """B3 is a battery AEMO publishes no stored energy for: it never appears in
    battery_capacity_monthly and must be counted on duid_mapping, not dropped."""
    p = tmp_path / "t3.duckdb"
    _build(p)
    con = duckdb.connect(str(p))
    con.execute("INSERT INTO duid_mapping VALUES ('NSW1','Own3','Site C','B3',2,4,'Battery Storage')")
    con.execute("INSERT INTO generation_30min VALUES ('2026-03-15 12:00:00','B3',2.0)")
    con.close()
    monkeypatch.setattr(appmod, "DB_PATH", str(p))
    return p


def test_unmeasured_unit_counted_on_mapping(db_unmeasured):
    df = appmod._battery_query(S, E, ["NSW1"])
    assert sorted(df["duid"]) == ["B1", "B3"]
    b3 = df[df.duid == "B3"].iloc[0]
    assert b3["discharge_mwh"] == 1.0
    assert b3["storage_mwh_h"] == 4 * 0.5
    assert df.attrs["n_commissioning"] == 1          # B2 only


def test_trend_unmeasured_unit_uses_mapping(db_unmeasured):
    raw = pd.DataFrame({"day": pd.to_datetime(["2026-03-15"]), "disch_mwh": [1.0], "chrg_mwh": [0.0],
                        "disch_rev": [1.0], "chrg_cost": [0.0], "n_rows": [1]})
    raw = appmod._battery_trend_add_usable(raw, ["B3"])
    out = appmod._battery_trend_compute(raw, 96.0)
    assert out["cycles"].iloc[0] == pytest.approx(1.0 / 4)
