"""Trends charts must not show the smoother warming up.

The EWM starts from the first day of data, and rooftop data starts a month
before SCADA, so the thermal-vs-renewables chart used to open with coal+gas
at zero and both lines ramping up. The lines must start only once a full
span of days is behind them, with both series present.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from aemo_dashboard.web.app import _get_trends_adapter

SPAN_DAYS = 30


@pytest.fixture(scope="module")
def adapter():
    a = _get_trends_adapter()
    a.region_select.value = "NEM"
    a.fuel_select.value = "VRE"
    a.smoothing_select.value = "EWM (30 days, balanced)"
    return a


def _xy(trace):
    return pd.to_datetime(pd.Series(trace.x)), np.asarray(trace.y, dtype=float)


def test_thermal_vs_renewables_has_no_warmup(adapter):
    fig = adapter._create_thermal_vs_renewables_chart()
    by_name = {t.name: t for t in fig.data}
    for name in ("renewable", "coal+gas"):
        x, y = _xy(by_name[name])
        assert np.isfinite(y).all()
        # No ramp from zero: the first value sits with the next quarter.
        assert y[0] > 0.7 * np.median(y[:90]), (name, y[0], np.median(y[:90]))
    # SCADA starts 1 Feb 2020, so a full span ends in early March 2020.
    x, _ = _xy(by_name["coal+gas"])
    assert x.iloc[0] >= pd.Timestamp("2020-02-01") + pd.Timedelta(days=SPAN_DAYS)
    assert x.iloc[0] <= pd.Timestamp("2020-03-15")


def test_both_lines_start_on_the_same_day(adapter):
    fig = adapter._create_thermal_vs_renewables_chart()
    starts = {t.name: _xy(t)[0].iloc[0] for t in fig.data}
    assert len(set(starts.values())) == 1, starts


def test_by_fuel_chart_has_no_warmup(adapter):
    fig = adapter._create_vre_by_fuel_chart()
    assert fig.data
    for t in fig.data:
        x, y = _xy(t)
        assert y[0] > 0.5 * np.median(y[:90]), (t.name, y[0])


def test_thermal_chart_is_labelled_as_generation_in_annualised_twh(adapter):
    from fastapi.testclient import TestClient
    from aemo_dashboard.web.app import app
    fig = adapter._create_thermal_vs_renewables_chart()
    assert fig.layout.yaxis.title.text == "TWh annualised"
    body = TestClient(app).get("/generation-mix/trends?region=NEM").text
    assert "thermal vs renewables generation" in body
    assert "thermal vs renewables share" not in body
