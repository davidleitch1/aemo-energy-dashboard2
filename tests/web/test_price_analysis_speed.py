"""Price Analysis over long ranges: same curve, no lost spikes, small page."""
import time

import numpy as np
import pandas as pd
import pytest
from statsmodels.nonparametric.smoothers_lowess import lowess

import aemo_dashboard.web.app as web


def _prices(n, seed=1):
    rng = np.random.default_rng(seed)
    t = np.arange(n)
    y = 80 + 40 * np.sin(t / 48 * 2 * np.pi) + 30 * np.sin(t / n * 9) + rng.normal(0, 15, n)
    y[rng.integers(0, n, n // 400)] = 15000
    return y


def _exact(y):
    x = np.arange(len(y))
    return lowess(y, x, frac=0.1, it=0, return_sorted=False)


def test_short_series_are_smoothed_exactly_as_before():
    y = _prices(2016)
    np.testing.assert_array_equal(web._smooth_region(y), _exact(y))


def test_long_series_follow_the_exact_curve():
    y = _prices(12000)
    exact, fast = _exact(y), web._smooth_region(y)
    assert np.abs(fast - exact).max() < 0.01 * (exact.max() - exact.min())


def test_smoothing_six_years_of_half_hours_is_quick():
    y = _prices(120_000)
    t = time.perf_counter()
    out = web._smooth_region(y)
    assert time.perf_counter() - t < 5 and np.isfinite(out).all()


def test_gaps_stay_gaps():
    y = _prices(12000)
    y[500:600] = np.nan
    out = web._smooth_region(y)
    assert np.isnan(out[500:600]).all() and np.isfinite(out[600:]).all()


def _series(n):
    return pd.Series(_prices(n), index=pd.date_range("2020-01-01", periods=n, freq="30min"))


def test_one_year_of_raw_prices_is_drawn_in_full():
    s = _series(17_520)
    assert web._thin_raw(s).equals(s)


def test_long_raw_prices_keep_each_days_high_and_low():
    s = _series(120_000)
    out = web._thin_raw(s)
    assert len(out) <= 2 * 2501 and out.index.is_monotonic_increasing and out.index.is_unique
    day = s.index.normalize()
    pd.testing.assert_series_equal(out.groupby(out.index.normalize()).max(), s.groupby(day).max(), check_freq=False)
    pd.testing.assert_series_equal(out.groupby(out.index.normalize()).min(), s.groupby(day).min(), check_freq=False)


def test_a_day_with_no_prices_is_left_as_a_gap():
    s = _series(120_000)
    s.iloc[480:528] = np.nan
    out = web._thin_raw(s)
    d = s.index[480].normalize()
    assert out[out.index.normalize() == d].isna().all() and (out.index.normalize() == d).any()


def test_smoothed_line_is_thinned_but_keeps_both_ends():
    s = _series(120_000)
    out = web._thin_smooth(s)
    assert len(out) <= 2501 and out.index[0] == s.index[0] and out.index[-1] == s.index[-1]
    assert web._thin_smooth(s.iloc[:2000]).equals(s.iloc[:2000])


@pytest.mark.parametrize("smooth", [True, False])
def test_page_uses_the_thinned_line(monkeypatch, smooth):
    s = _series(120_000)
    df = pd.DataFrame({"settlementdate": s.index, "regionid": "NSW1", "rrp": s.values})
    monkeypatch.setattr(web, "q", lambda *a, **k: df)
    monkeypatch.setattr(web, "_build_prices_stats_table", lambda *a: "")
    monkeypatch.setattr(web, "_build_tod_chart", lambda *a: "")
    html = web._prices_analysis_content(["NSW1"], "all", smooth, None, None)
    assert len(html) < 400_000
    assert ("low and high" in html) is (not smooth)
