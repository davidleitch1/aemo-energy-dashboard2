"""PASA > Coal outages: causes, averages and the page."""
from __future__ import annotations

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from aemo_dashboard.web import coal_outages as co
from aemo_dashboard.web.app import app

D = pd.Timestamp


def _daily(start, offs, cap=500.0, duid="U1"):
    days = pd.date_range(start, periods=len(offs))
    return pd.DataFrame({"duid": duid, "cap": cap, "day": days, "off": [float(x) for x in offs]})


def _plan(published, days, avail, state="", duid="U1"):
    return pd.DataFrame({"duid": duid, "day": pd.to_datetime(days), "published": D(published),
                         "state": state, "avail": avail})


def _days(start, n):
    return list(pd.date_range(start, periods=n))


def _causes(daily, *plans):
    return co.classify(daily, pd.concat(plans, ignore_index=True))["cause"].tolist()


def test_aemos_own_state_is_used_when_it_gives_one():
    d = _daily("2025-05-01", [500, 500])
    for state, cause in (("OUTAGEPLANBASIC", "planned"), ("OUTAGEPLANEXTEND", "planned"),
                         ("OUTAGEUNPLANFORCED", "unplanned"), ("DERATINGUNPLANMAINT", "unplanned")):
        assert _causes(d, _plan("2025-04-20", _days("2025-05-01", 2), 0, state)) == [cause] * 2


def test_a_plan_published_after_the_day_began_is_not_used():
    d = _daily("2025-05-01", [100])
    late = _plan("2025-05-01 12:00", ["2025-05-01"], 400, "OUTAGEUNPLANFORCED")
    early = _plan("2025-04-28", ["2025-05-01"], 500, "NODERATINGS")
    assert _causes(d, early, late) == ["none"]


def test_first_days_of_a_trip_take_the_cause_given_next():
    d = _daily("2025-05-01", [0, 500, 500, 500, 500, 60])
    p = [_plan("2025-04-01", _days("2025-05-01", 6), 500, "NODERATINGS"),
         _plan("2025-05-02 18:00", _days("2025-05-04", 2), 0, "OUTAGEUNPLANFORCED")]
    # the last day is a small reduction, not part of the outage
    assert _causes(d, *p) == ["none", "unplanned", "unplanned", "unplanned", "unplanned", "none"]


def test_unlabelled_outage_with_long_notice_is_planned_and_so_is_its_overrun():
    d = _daily("2022-05-01", [500] * 12)
    p = [_plan("2022-03-01", _days("2022-05-01", 12), 500),
         _plan("2022-03-02", _days("2022-05-01", 8), 0),
         _plan("2022-05-06", _days("2022-05-08", 5), 0)]
    out = co.classify(d, pd.concat(p, ignore_index=True))
    assert set(out["cause"]) == {"planned"} and out["estimated"].all()


def test_unlabelled_failure_stays_unplanned_however_long_it_lasts():
    """Callide C4: once out for a month, every later day was 'known' a month ahead."""
    d = _daily("2022-05-01", [500] * 120)
    p = [_plan("2022-03-01", _days("2022-05-01", 120), 500),
         _plan("2022-05-02 18:00", _days("2022-05-04", 117), 0)]
    assert set(_causes(d, *p)) == {"unplanned"}


def test_an_overhaul_inside_a_long_failure_does_not_make_the_rest_planned():
    """Callide C3, October 2022 to 2024."""
    d = _daily("2022-05-01", [500] * 100)
    p = [_plan("2022-03-01", _days("2022-05-01", 100), 500),
         _plan("2022-03-02", _days("2022-06-10", 10), 0),
         _plan("2022-05-02 18:00", _days("2022-05-04", 97), 0)]
    c = _causes(d, *p)
    assert c.count("planned") == 10 and set(c[40:50]) == {"planned"} and c[50] == "unplanned"


def test_an_outage_running_when_the_offers_start_keeps_its_true_start():
    """Callide C4 failed five weeks before the first offer we hold."""
    units = pd.DataFrame({"duid": ["U1"], "cap": [500.0]})
    p = pd.concat([_plan("2021-03-01", _days("2021-03-01", 150), 500),
                   _plan("2021-05-26 18:00", _days("2021-05-28", 60), 0)], ignore_index=True)
    offers = _daily("2021-07-01", [500] * 20)
    before = co.planned_offline(units, p, D("2021-07-01"))
    assert before["day"].max() == D("2021-06-30") and (before["off"] == 500).sum() == 34
    out = co.classify(pd.concat([before, offers], ignore_index=True), p)
    assert set(out[out["day"] >= D("2021-07-01")]["cause"]) == {"unplanned"}


def test_unlabelled_day_missing_from_the_plan_is_not_in_plan():
    d = _daily("2022-05-01", [120])
    assert _causes(d, _plan("2022-03-01", ["2022-05-01"], 500)) == ["none"]


def _frame():
    a = _daily("2026-01-01", [100, 300], duid="A1").assign(station="A", region="NSW1", cause="planned")
    b = _daily("2026-01-01", [0, 0], duid="A2").assign(station="A", region="NSW1", cause="none")
    c = _daily("2026-01-01", [500, 500], duid="B1").assign(station="B", region="QLD1",
                                                          cause=["unplanned", "planned"])
    return pd.concat([a, b, c], ignore_index=True).assign(estimated=False)


def test_averages_are_over_days_and_causes_add_to_the_total():
    t = co.averages(_frame(), "station").set_index("station")
    assert list(t.index) == ["B", "A"]
    assert t.loc["A", ["off", "planned", "cap", "pct"]].tolist() == [200, 200, 1000, 20]
    assert t.loc["B", ["off", "planned", "unplanned"]].tolist() == [500, 250, 250]
    assert len(co.averages(_frame(), "unit")) == 3


def test_long_periods_are_shown_by_week():
    d = pd.concat([_daily("2024-01-01", [70] * n).assign(cause="planned") for n in (400,)])
    assert co.over_time(d)[1] == "daily average"
    t, step = co.over_time(_daily("2024-01-01", [70] * 420).assign(cause="planned"))
    assert step == "weekly average" and len(t) == 60 and (t["planned"] == 70).all()


def test_windows():
    f, l = D("2021-07-01"), D("2026-12-23")
    assert co.window("1y", None, None, f, l)[:2] == (D("2025-12-24"), l)
    assert co.window("all", None, None, f, l)[0] == f
    assert co.window("custom", "2020-01-01", "2022-02-03", f, l)[:2] == (f, D("2022-02-03"))
    assert co.window("custom", "nonsense", "2022-02-03", f, l)[2] == "last 30 days"


def test_days_without_a_bid_file_are_named():
    d = _daily("2026-11-06", [1, 1, 1]).drop(index=1)
    assert "07 Nov 2026" in co.missing_days(d, D("2026-11-06"), D("2026-11-08"))
    assert co.missing_days(_daily("2026-11-06", [1, 1]), D("2026-11-06"), D("2026-11-07")) == ""


# ------------------------------------------------------------ live data

def test_known_callide_c_failures_are_unplanned():
    d = co.load_daily()
    out = d[(d["off"] > 200) & (d["cause"] != "none")]
    out = out[out["estimated"]]        # AEMO's own labels take over in October 2023
    c4 = out[(out["duid"] == "CPP_4") & (out["day"] < D("2023-01-01"))]
    c3 = out[(out["duid"] == "CPP_3") & (out["day"].dt.year == 2023)]
    assert (c4["cause"] == "unplanned").all() and len(c4) > 500
    assert (c3["cause"] == "unplanned").mean() > 0.9 and len(c3) > 250


@pytest.fixture(scope="module")
def client():
    return TestClient(app)


def test_page_renders_with_a_sortable_table(client):
    h = client.get("/pasa/coal").text
    for text in ("Coal outages", "Coal capacity offline", "Average MW offline by station",
                 'class="itk-sort"', "Eraring", "Gladstone", "Loy Yang", "Highest day"):
        assert text in h, text
    assert "table.itk-sort th" in client.get("/pasa/coal").text      # sorting code is on the page


def test_region_choice_filters_and_bad_values_fall_back(client):
    h = client.get("/pasa/coal?region=VIC1&range=90d&by=unit").text
    assert "LYA1" in h and "ER01" not in h and "Average MW offline by unit" in h
    assert client.get("/pasa/coal?region=TAS1&range=zz&by=zz").status_code == 200


def test_long_range_says_what_is_estimated(client):
    h = client.get("/pasa/coal?range=all").text
    assert "weekly average" in h and "are estimated from" in h and "Liddell" in h
    assert "are estimated from" not in client.get("/pasa/coal?range=90d").text


def test_other_pasa_subtabs_still_take_a_single_region(client):
    h = client.get("/pasa/coal?region=QLD1").text
    assert "/pasa/now?region=QLD1" in h
    assert "/pasa/now?region=NEM" in client.get("/pasa/coal?region=QLD1,VIC1").text
