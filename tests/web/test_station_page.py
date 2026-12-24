"""Station page: loss factors, revenue after losses, outages, limits, offers."""
from __future__ import annotations

import re

import duckdb
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from aemo_dashboard.web import app as web
from aemo_dashboard.web import network, pasa_data
from aemo_dashboard.web import station_page as sp

T = pd.Timestamp


@pytest.fixture(scope="module")
def client():
    return TestClient(web.app)


@pytest.fixture
def factors():
    return pd.DataFrame(
        [("G1", "GENERATOR", "C1", T("2025-07-01"), T("2026-07-01"), 0.90, 0.90, 1.0),
         ("G1", "GENERATOR", "C1", T("2026-07-01"), T("2100-01-01"), 0.80, 0.80, 1.1),
         ("G2", "GENERATOR", "C1", T("2026-07-01"), T("2100-01-01"), 0.80, 0.80, 1.1),
         ("B1", "BIDIRECTIONAL", "C2", T("2026-07-01"), T("2100-01-01"), 0.97, 0.98, 1.0)],
        columns=["duid", "dispatch_type", "connection_point", "start_date", "end_date",
                 "tlf_gen", "tlf_load", "dlf"])


# ── Loss factors ───────────────────────────────────────────────────────────

def test_factor_is_the_one_in_force_and_includes_distribution(factors):
    assert sp.factor_at(factors, "G1", "2026-06-30") == pytest.approx(0.90)
    assert sp.factor_at(factors, "G1", "2026-07-01") == pytest.approx(0.88)
    assert sp.factor_at(factors, "B1", "2026-12-01", "tlf_load") == pytest.approx(0.98)
    assert pd.isna(sp.factor_at(factors, "G2", "2026-06-30"))


def test_factor_history_joins_units_only_when_every_year_matches(factors):
    h = sp.factor_history(factors, ["G1", "G2"], False, "2026-12-24")
    assert "2026–27" in h and h.count("0.8800") == 2 and "G1, G2" not in h
    same = factors.assign(duid=factors.duid.replace("G2", "G3"))
    same = pd.concat([same, same[same.duid == "G3"].assign(duid="G4")])
    assert "G3, G4" in sp.factor_history(same, ["G3", "G4"], False, "2026-12-24")
    assert "not published" in sp.factor_history(factors.head(0), ["X"], False, "2026-12-24")


def test_revenue_after_losses_against_a_separate_calculation():
    """Across 1 July 2026, when the factors changed; interval by interval in pandas."""
    s, e = T("2026-06-25"), T("2026-07-06")
    got = sp.unit_results(["DARLSF1", "HPR1"], s, e, "generation_30min",
                          "prices_30min").set_index("duid")
    f = pd.read_parquet(sp.LOSS_PATH)
    for duid, region in (("DARLSF1", "NSW1"), ("HPR1", "SA1")):
        g = web.q("SELECT settlementdate t, scadavalue mw FROM generation_30min WHERE duid=? "
                  "AND settlementdate>=? AND settlementdate<?", [duid, s, e]).set_index("t").mw
        p = web.q("SELECT settlementdate t, rrp FROM prices_30min WHERE regionid=? "
                  "AND settlementdate>=? AND settlementdate<?", [region, s, e]).set_index("t").rrp
        x = pd.DataFrame({"mw": g, "p": p}).dropna()
        ff = f[f.duid == duid].sort_values("start_date")
        k = ff.start_date.searchsorted(x.index, side="left") - 1
        out = (x.mw.clip(lower=0) * 0.5 * x.p).to_numpy()
        inn = ((-x.mw).clip(lower=0) * 0.5 * x.p).to_numpy()
        r = got.loc[duid]
        assert r.out_rev == pytest.approx(out.sum(), rel=1e-9)
        assert r.out_rev_net == pytest.approx((out * (ff.tlf_gen * ff.dlf).to_numpy()[k]).sum())
        assert r.in_cost_net == pytest.approx((inn * (ff.tlf_load * ff.dlf).to_numpy()[k]).sum())
        assert r.covered == pytest.approx(1)
    assert len(set((f[f.duid == "DARLSF1"].tlf_gen).tail(2))) == 2      # the change is exercised


def test_table_total_equals_the_page_header():
    s, e = T("2026-10-01"), T("2026-11-01")
    ids = web._resolve_station_subject(None, "Bayswater")[0]
    r = sp.unit_results(ids, s, e, "generation_30min", "prices_30min")
    st = web._station_stats(ids, ["NSW1"], False, 1, s, e, "generation_30min", "prices_30min")
    assert len(r) == 4
    assert r.out_rev.sum() / 1e6 == pytest.approx(st["rev_m"])
    assert r.out_mwh.sum() / 1e3 == pytest.approx(st["gen_gwh"])


def test_no_factor_file_leaves_blanks_not_zeros(monkeypatch):
    monkeypatch.setattr(sp, "LOSS_PATH", "/nowhere/loss.parquet")
    r = sp.unit_results(["BW01"], T("2026-10-01"), T("2026-10-03"), "generation_30min",
                        "prices_30min").iloc[0]
    assert r.out_rev > 0 and pd.isna(r.out_rev_net)
    h = sp.units_html(["BW01"], False, T("2026-10-01"), T("2026-10-03"), "generation_30min",
                      "prices_30min", "7d", "x")
    assert "No loss factor published yet for BW01" in h
    assert not sp.load_offers(["BW01"], T("2026-10-01"), T("2026-10-03")).empty


# ── Offers ─────────────────────────────────────────────────────────────────

@pytest.fixture
def bids(tmp_path, monkeypatch, factors):
    """One unit, one interval ending 12:05: 10 MW at each of ten prices, 65 MW available."""
    db, lf = tmp_path / "bids.duckdb", tmp_path / "loss.parquet"
    factors.assign(duid="U1").iloc[[1]].assign(tlf_gen=0.8, tlf_load=0.5).to_parquet(lf)
    con = duckdb.connect(str(db))
    price = [-1000, 0, 39, 41, 79, 100, 200, 260, 1000, 18000]
    pc, vc = (", ".join(f"{n}{k} DOUBLE" for k in range(1, 11)) for n in ("priceband", "bandavail"))
    con.execute(f"CREATE TABLE bid_price_bands(settlementdate TIMESTAMP, duid VARCHAR, direction VARCHAR, {pc})")
    con.execute(f"CREATE TABLE bid_volume5(settlementdate TIMESTAMP, duid VARCHAR, direction VARCHAR, maxavail DOUBLE, {vc})")
    for d in ("GEN", "LOAD"):
        con.execute(f"INSERT INTO bid_price_bands VALUES ('2026-10-05','U1','{d}',{','.join(map(str, price))})")
        con.execute(f"INSERT INTO bid_volume5 VALUES ('2026-10-05 12:05','U1','{d}',65,{','.join(['10'] * 10)})")
    con.close()
    monkeypatch.setattr(sp, "BIDS_DB", str(db))
    monkeypatch.setattr(sp, "LOSS_PATH", str(lf))


def test_offers_are_banded_at_the_regional_price_up_to_availability(bids):
    # factor 0.8: regional $50 is $40 at the unit, $100 is $80, $300 is $240
    r = sp.load_offers(["U1"], T("2026-10-05"), T("2026-10-06"))
    assert list(r.index) == [12]
    assert r.iloc[0].tolist() == [20, 10, 20, 15, 0]      # 65 MW available cuts the dearest


def test_bids_to_buy_fill_from_the_dearest_band(bids):
    # factor 0.5: above $300 regional is above $150 at the unit: 200, 260, 1000, 18000
    r = sp.load_offers(["U1"], T("2026-10-05"), T("2026-10-06"), "LOAD")
    assert r.iloc[0].tolist() == [0, 0, 5, 20, 40]
    assert r.iloc[0].sum() == 65


def test_highest_offers_sit_at_the_market_cap_once_losses_are_removed():
    """Why offers are divided by the factor: many units' top band is cap x factor."""
    q = sp._q("SELECT b.duid, MAX(b.priceband10 / l.tlf_gen) AS p FROM bid_price_bands b JOIN "
              f"read_parquet('{sp.LOSS_PATH}') l ON l.duid = b.duid AND b.settlementdate >= "
              "l.start_date AND b.settlementdate < l.end_date WHERE b.direction = 'GEN' AND "
              "b.settlementdate = '2026-12-20' GROUP BY 1", db=sp.BIDS_DB)
    assert ((q.p - 23200).abs() < 5).mean() > 0.6


def test_offers_window_stops_at_a_year_and_at_the_last_published_day():
    s, e = sp.offers_window(T("2020-01-01"), T("2100-01-01"))
    assert e - s == pd.Timedelta(days=365) and e < T("2100-01-01")
    s, e = sp.offers_window(e - pd.Timedelta(hours=2), e)
    assert e - s == pd.Timedelta(days=1)


# ── Outages ────────────────────────────────────────────────────────────────

def test_outages_ahead_leaves_out_finished_and_marks_open_ended():
    units = pd.DataFrame({"duid": ["A", "B"], "capacity_mw": [500.0, 400.0], "fuel": "Coal"})
    days = pd.date_range("2026-12-01", "2027-03-31")
    mt = pd.concat([pd.DataFrame({"DUID": d, "DAY": days, "PASAUNITSTATE": "NODERATINGS",
                                  "PASAAVAILABILITY": c}) for d, c in (("A", 500.0), ("B", 400.0))])
    def out(d, a, b):
        m = (mt.DUID == d) & mt.DAY.between(a, b)
        mt.loc[m, ["PASAUNITSTATE", "PASAAVAILABILITY"]] = ["OUTAGEPLANBASIC", 0.0]
    mt = mt.reset_index(drop=True)
    out("A", "2026-12-02", "2026-12-05"); out("A", "2027-01-10", "2027-01-19"); out("B", "2027-02-01", "2027-03-31")
    e = sp.outages_ahead(units, mt, 40.0, T("2026-12-24 20:00"))
    assert e[["duid", "open"]].values.tolist() == [["A", False], ["B", True]]
    assert e.return_date.iloc[0] == T("2027-01-20") and e.mw.tolist() == [500.0, 400.0]
    assert sp.outage_threshold(units) == 40.0


# ── Network limits ─────────────────────────────────────────────────────────

def test_a_generator_lists_only_constraints_that_hold_it_back():
    s, e = T("2025-12-24"), T("2026-12-23")
    h = sp.network_html(["ER01"], "Coal", s, e, "1y")
    p = sp.network_period(s, e)
    want = network.q("SELECT constraintid, SUM(n_intervals) n FROM unit_constraint_daily WHERE "
                     "duid='ER01' AND direction='discharge' AND day BETWEEN ? AND ? GROUP BY 1 "
                     "ORDER BY n DESC, 1 LIMIT 10", [p.start, p.end]).constraintid.map(sp.esc)
    assert [c for c in want if c not in h] == []
    assert h.count("<tr>") - 3 == len(want)
    assert "Curtailed" not in h and "Curtailed" in sp.network_html(["DARLSF1"], "Solar", s, e, "1y")


# ── Page ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("q,cards", [
    ("station=Bayswater&range=30d", ["outages", "network", "offers"]),
    ("duid=DARLSF1&range=90d", ["network", "offers"]),
    ("duid=HPR1&range=7d", ["network", "offers"]),
    ("duid=PUMP1&range=30d", ["network", "offers"]),
    ("duid=HPRG1&range=30d", ["network", "offers"])])     # stopped running in 2024: was a 500
def test_page_and_its_cards_load(client, q, cards):
    t = client.get("/station-analysis?" + q)
    assert t.status_code == 200 and "Result by unit and loss factors" in t.text
    urls = re.findall(r'hx-get="(/station-analysis/[^"]+)"', t.text)
    assert [u.split("?")[0].rsplit("/", 1)[1] for u in urls] == cards
    for u in urls:
        r = client.get(u.replace("&amp;", "&"))
        assert r.status_code == 200 and ">nan<" not in r.text


def test_fleet_view_is_unchanged(client):
    t = client.get("/station-analysis?fuel=Coal&region=NSW1&range=7d").text
    assert "station-card" not in t.split('id="tab-body"')[1] and "Loading" not in t


def test_unknown_card_or_unit_is_not_found(client):
    assert client.get("/station-analysis/nope?duid=BW01").status_code == 404
    assert client.get("/station-analysis/offers?duid=NOPE").status_code == 404


def test_one_unit_links_to_its_station(client):
    assert "all of Bayswater" in client.get("/station-analysis?duid=BW01&range=7d").text
    assert "all of" not in client.get("/station-analysis?duid=DARLSF1&range=7d").text
