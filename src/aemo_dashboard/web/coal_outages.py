"""PASA > Coal outages: how much coal capacity was offline, where, and why.

MW offline is capacity less the availability in the unit's own offers (PASA
availability, which still counts a unit that could run but was not committed),
averaged over each trading day (04:00 to 04:00).

Cause. From late October 2023 it is the state AEMO's medium-term plan (MT-PASA) gave
the unit for that day, in the last plan published before the day began. Earlier
plans carry availability but no state, so for those days:
  * not in the plan at all          -> "not in plan", as in the labelled years;
  * in the plan 28 days before the day and 14 days before the unit went down
                                     -> planned. If that holds within the first
    8 days, the whole outage is planned, overrun included; if only later (an
    overhaul falling inside a long failure), just the days it holds for;
  * otherwise                        -> unplanned.
Both notice periods matter. Without the second, a unit that failed and stayed
out would turn "planned" after four weeks (Callide C4, May 2021 to 2024). Tuned
on 2026 (92% of MW-days match AEMO's label), tested on Nov 2023 to Sep 2025 (84%).

A plan starts about two days ahead, so the first days of a sudden outage are not
in it. While at least half the unit is out, those days take the cause the plan
gave next (or, at the end of an outage, last).
"""
from __future__ import annotations

import os
import threading
import time
from urllib.parse import quote

import duckdb
import pandas as pd
import plotly.graph_objects as go

try:                       # tests import aemo_dashboard.web.coal_outages
    from . import network
except ImportError:        # uvicorn runs `app:app` from this directory
    import network

DATA_DIR = "/Users/davidleitch/aemo_production/data"
AEMO_DB = os.environ.get("AEMO_DB_PATH", f"{DATA_DIR}/aemo_readonly.duckdb")
BIDS_DB = os.environ.get("BIDS_DUCKDB_PATH", f"{DATA_DIR}/bids_readonly.duckdb")
PLAN_FILES = [f"{DATA_DIR}/coal_mtpasa_history_2020_2025.parquet",
              f"{DATA_DIR}/outages_mtpasa_history.parquet"]

REGIONS = ["NSW1", "QLD1", "VIC1"]
RANGES = [("30d", "30D"), ("90d", "90D"), ("ytd", "YTD"), ("1y", "1Y"), ("3y", "3Y"),
          ("all", "All")]
RANGE_DAYS = {"30d": (30, "last 30 days"), "90d": (90, "last 90 days"),
              "1y": (365, "last 12 months"), "3y": (1096, "last 3 years")}
STATION_RANGES = {"30d", "90d", "ytd", "1y"}
VIEWS = [("station", "Station"), ("unit", "Unit")]
CAUSES = [("planned", "Planned", "#205EA6"), ("unplanned", "Unplanned", "#AF3029"),
          ("none", "Not in plan", "#AD8301")]
WEEKLY_ABOVE_DAYS = 400
NOTICE_DAYS, BEFORE_START_DAYS, FIRST_DAYS = 28, 14, 8
TTL = 1800.0

CSS = """
.netw table.itk-sort th { cursor:pointer; }
.netw table.itk-sort th:hover { color:#100f0f; }
.netw table.itk-sort tfoot td { border-top:1px solid #b7b5ac; font-weight:600; }
"""

SORT_JS = """
/* Click a heading to sort a table.itk-sort by that column's data-v values. */
document.addEventListener("click", function (e) {
  var th = e.target.closest && e.target.closest("table.itk-sort th");
  if (!th) return;
  var table = th.closest("table"), i = th.cellIndex, body = table.tBodies[0];
  var text = th.dataset.kind === "text";
  var down = th.dataset.dir ? th.dataset.dir !== "down" : !text;
  table.querySelectorAll("th").forEach(function (h) {
    delete h.dataset.dir; h.classList.remove("sorted");
    h.textContent = h.textContent.replace(/ [\\u25BC\\u25B2]$/, "");
  });
  th.dataset.dir = down ? "down" : "up"; th.classList.add("sorted");
  th.textContent += down ? " \\u25BC" : " \\u25B2";
  Array.from(body.rows).sort(function (a, b) {
    var x = a.cells[i].dataset.v, y = b.cells[i].dataset.v;
    var c = text ? x.localeCompare(y) : x - y;
    return down ? -c : c;
  }).forEach(function (r) { body.appendChild(r); });
});
"""

esc = network.esc


# ---------------------------------------------------------------- data

def _q(sql: str, params: list | None = None, db: str = AEMO_DB) -> pd.DataFrame:
    conn = duckdb.connect(db, read_only=True)
    try:
        return conn.execute(sql, params or []).df()
    finally:
        conn.close()


def classify(daily: pd.DataFrame, plans: pd.DataFrame) -> pd.DataFrame:
    """Add `cause` (planned, unplanned, none) and `estimated` to each unit-day.

    daily: duid, cap, day, off (mean MW offline).
    plans: duid, day, published, state ('' where AEMO gave none), avail; one row
    per change, so the row in force is the latest published at or before a time.
    """
    c = duckdb.connect()
    try:
        c.register("daily_df", daily)
        c.register("plans_df", plans)
        c.execute("""CREATE TABLE p AS SELECT duid, day::DATE AS day,
                     published::TIMESTAMP AS published, state, avail FROM plans_df""")
        return c.execute(f"""
            WITH a AS (SELECT duid, cap, day::DATE AS day, off, off >= 0.5 * cap AS out
                         FROM daily_df),
            b AS (SELECT *, out AND NOT COALESCE(LAG(out) OVER w AND
                                LAG(day) OVER w = day - 1, FALSE) AS begins
                    FROM a WINDOW w AS (PARTITION BY duid ORDER BY day)),
            e AS (SELECT *, SUM(begins::INT) OVER (PARTITION BY duid ORDER BY day) AS ep FROM b),
            s AS (SELECT *, CASE WHEN out THEN MIN(day) FILTER (WHERE out)
                                 OVER (PARTITION BY duid, ep) ELSE day END AS began FROM e),
            known AS (SELECT s.*, COALESCE(p.state, '') AS state,
                             s.cap - COALESCE(p.avail, s.cap) >= 0.5 * s.off AND s.off > 0 AS in_plan,
                             LEAST(s.day - {NOTICE_DAYS}, s.began - {BEFORE_START_DAYS})::TIMESTAMP AS t
                        FROM s ASOF LEFT JOIN p ON s.duid = p.duid AND s.day = p.day
                             AND s.day + INTERVAL 4 HOUR >= p.published),
            early AS (SELECT k.*, k.cap - COALESCE(p.avail, k.cap) >= 0.5 * k.off AND k.off > 0 AS noticed
                        FROM known k ASOF LEFT JOIN p ON k.duid = p.duid AND k.day = p.day
                             AND k.t >= p.published),
            r AS (SELECT *, noticed OR (out AND BOOL_OR(noticed AND day < began + {FIRST_DAYS})
                                 OVER (PARTITION BY duid, ep, out)) AS planned_est FROM early),
            c0 AS (SELECT *, CASE WHEN state LIKE '%UNPLAN%' THEN 'unplanned'
                                  WHEN state LIKE '%PLAN%' THEN 'planned'
                                  WHEN state <> '' OR NOT in_plan THEN NULL
                                  WHEN planned_est THEN 'planned' ELSE 'unplanned' END AS c FROM r)
            SELECT duid, cap, day::TIMESTAMP AS day, off, state = '' AS estimated,
                   COALESCE(c, CASE WHEN out THEN COALESCE(
                       FIRST_VALUE(c IGNORE NULLS) OVER (PARTITION BY duid, ep, out ORDER BY day
                           ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),
                       LAST_VALUE(c IGNORE NULLS) OVER (PARTITION BY duid, ep, out ORDER BY day
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) END, 'none') AS cause
              FROM c0 ORDER BY duid, day""").df()
    finally:
        c.close()


def planned_offline(units: pd.DataFrame, plans: pd.DataFrame, first: pd.Timestamp) -> pd.DataFrame:
    """Unit-days before `first` as the plans had them: duid, cap, day, off.

    The offers start on 1 July 2021. An outage already running then needs its
    true start, or it would look like one that was known in advance."""
    c = duckdb.connect()
    try:
        c.register("u", units)
        c.register("plans_df", plans)
        return c.execute("""
            WITH p AS (SELECT duid, day::DATE AS day, published::TIMESTAMP AS published, avail
                         FROM plans_df),
            g AS (SELECT duid, cap, x::DATE AS day FROM u, (SELECT UNNEST(generate_series(
                    (SELECT MIN(published)::DATE + 5 FROM p)::TIMESTAMP, ?::TIMESTAMP - INTERVAL 1 DAY,
                    INTERVAL 1 DAY)) AS x))
            SELECT g.duid, g.cap, g.day::TIMESTAMP AS day,
                   GREATEST(g.cap - COALESCE(p.avail, g.cap), 0) AS off
              FROM g ASOF LEFT JOIN p ON g.duid = p.duid AND g.day = p.day
                   AND g.day + INTERVAL 4 HOUR >= p.published""", [first]).df()
    finally:
        c.close()


def _load() -> pd.DataFrame:
    units = _q("""SELECT duid, region, "site name" AS station, capacity_mw AS cap
                    FROM duid_mapping WHERE fuel = 'Coal'""")
    marks = ", ".join("?" * len(units))
    ids = units["duid"].tolist()
    avail = _q(f"""SELECT duid, CAST(settlementdate - INTERVAL 245 MINUTE AS DATE) AS day,
                          AVG(GREATEST(m.cap - pasaavailability, 0)) AS off
                     FROM bid_volume5 JOIN (SELECT UNNEST(?::VARCHAR[]) AS duid,
                                                   UNNEST(?::DOUBLE[]) AS cap) m USING (duid)
                    WHERE direction = 'GEN' GROUP BY ALL""",
               [ids, units["cap"].astype(float).tolist()], db=BIDS_DB)
    conn = duckdb.connect()
    try:
        plans = conn.execute(f"""
            SELECT DUID AS duid, DAY AS day, PUBLISH_DATETIME AS published,
                   PASAUNITSTATE AS state, PASAAVAILABILITY AS avail
              FROM read_parquet(?) WHERE DUID IN ({marks})""",
            [[f for f in PLAN_FILES if os.path.exists(f)], *ids]).df()
    finally:
        conn.close()
    offers = avail.merge(units[["duid", "cap"]], on="duid")
    first = offers["day"].min()
    earlier = planned_offline(units[["duid", "cap"]], plans, first)
    daily = classify(pd.concat([earlier, offers], ignore_index=True), plans)
    daily = daily[daily["day"] >= first]
    return daily.merge(units[["duid", "region", "station"]], on="duid")


_cache: dict = {"t": 0.0, "df": None}
_lock = threading.Lock()


def load_daily() -> pd.DataFrame:
    """Every coal unit-day since July 2021; bids arrive once a day, so cached."""
    with _lock:
        if _cache["df"] is None or time.monotonic() - _cache["t"] > TTL:
            _cache.update(df=_load(), t=time.monotonic())
        return _cache["df"]


def window(slug: str, start: str | None, end: str | None, first: pd.Timestamp,
           last: pd.Timestamp) -> tuple[pd.Timestamp, pd.Timestamp, str]:
    """First and last day shown (inclusive) and the words for the heading."""
    if slug == "custom":
        s, e = pd.to_datetime(start, errors="coerce"), pd.to_datetime(end, errors="coerce")
        if pd.notna(s) and pd.notna(e) and s <= e and s <= last and e >= first:
            s, e = max(s.normalize(), first), min(e.normalize(), last)
            return s, e, f"{s:%d %b %Y} to {e:%d %b %Y}"
        slug = "30d"
    if slug == "ytd":
        return pd.Timestamp(last.year, 1, 1), last, "year to date"
    if slug == "all":
        return first, last, f"since {first:%b %Y}"
    n, label = RANGE_DAYS.get(slug, RANGE_DAYS["1y"])
    return max(first, last - pd.Timedelta(days=n - 1)), last, label


def averages(df: pd.DataFrame, by: str) -> pd.DataFrame:
    """Mean MW offline per station or unit over the days in df, split by cause."""
    key = ["station", "region"] if by == "station" else ["duid", "station", "region"]
    days = df["day"].nunique()
    cap = df.drop_duplicates("duid").groupby(key)["cap"].sum()
    t = (df.pivot_table(index=key, columns="cause", values="off", aggfunc="sum", fill_value=0.0)
         .reindex(columns=[c for c, _, _ in CAUSES], fill_value=0.0) / days)
    t["cap"], t["off"] = cap, t.sum(axis=1)
    t["pct"] = 100 * t["off"] / t["cap"]
    return t.reset_index().sort_values("off", ascending=False, ignore_index=True)


def over_time(df: pd.DataFrame) -> tuple[pd.DataFrame, str]:
    """MW offline by cause per day, or per week (Monday start) for long periods."""
    t = (df.pivot_table(index="day", columns="cause", values="off", aggfunc="sum", fill_value=0.0)
         .reindex(columns=[c for c, _, _ in CAUSES], fill_value=0.0))
    if len(t) <= WEEKLY_ABOVE_DAYS:
        return t, "daily average"
    return t.resample("W-MON", label="left", closed="left").mean(), "weekly average"


def estimated_until(df: pd.DataFrame) -> pd.Timestamp | None:
    """Last day on which most units had no AEMO state, or None."""
    share = df.groupby("day")["estimated"].mean()
    est = share[share > 0.5]
    return est.index.max() if len(est) else None


# ---------------------------------------------------------------- page

def missing_days(df: pd.DataFrame, s: pd.Timestamp, e: pd.Timestamp) -> str:
    """Days in the period with no offers, in words ('' if none)."""
    gaps = pd.date_range(s, e).difference(pd.DatetimeIndex(df["day"].unique()))
    if not len(gaps):
        return ""
    if len(gaps) > 5:
        return f" {len(gaps)} days have no data and are left out."
    return (" No AEMO bid file for " + ", ".join(f"{d:%d %b %Y}" for d in gaps)
            + ", so left out.")


def _figure(t: pd.DataFrame, est: pd.Timestamp | None, step: str) -> go.Figure:
    fig = go.Figure()
    weekly = step.startswith("weekly")
    when = "week of %{x|%d %b %Y}" if weekly else "%{x|%d %b %Y}"
    mid = t.index + pd.Timedelta(hours=84 if weekly else 12)
    for key, label, colour in CAUSES:
        fig.add_trace(go.Bar(x=t.index, y=t[key].round(1), name=label, offset=0,
                             width=(7 if weekly else 1) * 86_400_000,
                             marker=dict(color=colour, line_width=0),
                             hovertemplate=f"{label} %{{y:,.0f}} MW<extra></extra>"))
    fig.add_trace(go.Scatter(x=mid, y=t.sum(axis=1).round(1), mode="lines", name="Total",
                             line=dict(width=0), showlegend=False,
                             hovertemplate="Total %{y:,.0f} MW<extra></extra>"))
    network._layout(fig, 380, barmode="stack", bargap=0, hovermode="x unified")
    fig.update_xaxes(hoverformat="%d %b %Y")
    fig.update_yaxes(rangemode="tozero", title=dict(text="MW offline", font=dict(size=11)))
    if est is not None and t.index.min() < est < t.index.max():
        x = est + pd.Timedelta(days=1)
        fig.add_shape(type="line", x0=x, x1=x, y0=0, y1=1, yref="paper",
                      line=dict(color="#6F6E69", width=1, dash="dot"))
        fig.add_annotation(x=x, y=1, yref="paper", xanchor="right", yanchor="top",
                           showarrow=False, text="planned / unplanned estimated  ",
                           font=dict(size=11, color="#6F6E69"))
    return fig


def _table(a: pd.DataFrame, by: str, range_slug: str) -> str:
    rng = range_slug if range_slug in STATION_RANGES else "1y"
    heads = [("Station", "text"), ("Region", "text"), ("Capacity MW", ""), ("MW offline", ""),
             ("Planned", ""), ("Unplanned", ""), ("Not in plan", ""), ("% of capacity", "")]
    if by == "unit":
        heads.insert(0, ("Unit", "text"))
    head = "".join(
        f'<th data-kind="{kind}" class="{"" if kind else "r"}{" sorted" if h == "MW offline" else ""}"'
        f'{" data-dir=down" if h == "MW offline" else ""}>{h}{" ▼" if h == "MW offline" else ""}</th>'
        for h, kind in heads)

    def nums(r) -> str:
        return "".join(f'<td class="r" data-v="{v:.4f}">{v:,.{d}f}</td>' for v, d in
                       ((r["cap"], 0), (r["off"], 0), (r["planned"], 0), (r["unplanned"], 0),
                        (r["none"], 0), (r["pct"], 1)))

    rows = []
    for _, r in a.iterrows():
        name = r["station"] or ""
        cells = ""
        if by == "unit":
            cells = (f'<td data-v="{esc(r["duid"])}">'
                     + network.link(f"/station-analysis?duid={quote(r['duid'])}&range={rng}", r["duid"])
                     + "</td>")
        cells += (f'<td data-v="{esc(name)}">'
                  + network.link(f"/station-analysis?station={quote(name)}&range={rng}", name) + "</td>"
                  + f'<td data-v="{r["region"]}">{r["region"][:-1]}</td>')
        rows.append(f"<tr>{cells}{nums(r)}</tr>")
    tot = a[["cap", "off", "planned", "unplanned", "none"]].sum()
    tot["pct"] = 100 * tot["off"] / tot["cap"]
    pad = "<td></td>" * (len(heads) - 7)
    return (f'<div class="tbl-wrap"><table class="itk-sort"><thead><tr>{head}</tr></thead>'
            f'<tbody>{"".join(rows)}</tbody>'
            f'<tfoot><tr><td>Total</td>{pad}{nums(tot)}</tr></tfoot></table></div>')


def content_html(regions: list[str], range_slug: str, by: str,
                 start: str | None = None, end: str | None = None) -> str:
    try:
        every = load_daily()
    except Exception as exc:
        return network.placeholder(f"Coal availability could not be read ({type(exc).__name__}).")
    s, e, label = window(range_slug, start, end, every["day"].min(), every["day"].max())
    df = every[every["region"].isin(regions) & every["day"].between(s, e)]
    if df.empty:
        return network.placeholder("No coal data in this period.")
    a = averages(df, by)
    t, step = over_time(df)
    est = estimated_until(df)
    by_day = df.groupby("day")["off"].sum()
    cap = a["cap"].sum()
    where = ", ".join(r[:-1] for r in regions)
    src = ('<div class="sub" style="text-align:right;font-style:italic;font-size:10px">'
           'Data: AEMO &middot; plot: ITK</div>')
    tiles = [("Average offline", f"{by_day.mean():,.0f} MW"),
             ("Share of coal capacity", f"{100 * by_day.mean() / cap:.0f}%")]
    tiles += [(name, f"{a[key].sum():,.0f} MW") for key, name, _ in CAUSES]
    tiles.append((f"Highest day, {by_day.idxmax():%d %b %Y}", f"{by_day.max():,.0f} MW"))
    note = ("MW offline is capacity less the availability the unit offered, averaged over each "
            "trading day, so partial reductions count. Unplanned covers forced outages and "
            "maintenance AEMO lists as unplanned. Not in plan is what AEMO’s medium-term plan did "
            "not show by that day: mostly short trips and small reductions.")
    if est is not None:
        note += (f" Up to {est:%d %b %Y} AEMO’s plans gave no reason, so planned and unplanned "
                 "are estimated from how far ahead the outage was in the plan. On the two "
                 "years after that, the same estimate matches AEMO’s reason for 84% of the MW.")
    if s < pd.Timestamp(2023, 5, 1) and "NSW1" in regions:
        note += " Liddell, which closed in April 2023, is not included."
    note += missing_days(df, s, e)
    return (f'<div class="netw">{network.tiles_html(tiles)}</div><div class="prices-stack">'
            f'<div class="card netw"><h3>Coal capacity offline &middot; {where} &middot; '
            f'{label}, {step}</h3>{network.plot_html(_figure(t, est, step), 380)}{src}</div>'
            f'<div class="card netw"><h3>Average MW offline by {by} &middot; {where} &middot; '
            f'{label}</h3>{_table(a, by, range_slug)}'
            f'<div class="sub">{note}</div>{src}</div></div>')
