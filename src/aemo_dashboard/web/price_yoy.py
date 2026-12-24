"""Prices, year on year: spot price by time of day, what changed in the
supply-demand balance, and capacity offered by price band, this period against
the same period a year earlier.

Framework-free; app.py serves it at /prices/yoy. Slots are labelled by the
slot-end hour (0.5..24), NEM time. A slot belongs to a time-of-day block by its
start hour. Windows come from demand_tod.windows, plus a quarter-to-date range.
"""
from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import duckdb
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

try:
    from . import demand_tod
except ImportError:        # uvicorn runs `app:app` from this directory
    import demand_tod

AEMO_DB = os.environ.get(
    "AEMO_DUCKDB_PATH",
    "/Users/davidleitch/aemo_production/data/aemo_readonly.duckdb")
BIDS_DB = os.environ.get(
    "BIDS_DUCKDB_PATH",
    "/Users/davidleitch/aemo_production/data/bids_readonly.duckdb")

REGIONS = [("NEM", "NEM"), ("NSW1", "NSW"), ("QLD1", "QLD"),
           ("VIC1", "VIC"), ("SA1", "SA"), ("TAS1", "TAS")]
REGION_LABELS = {"NEM": "NEM", "NSW1": "NSW", "QLD1": "QLD", "VIC1": "VIC",
                 "SA1": "SA", "TAS1": "TAS"}
RANGES = [("7d", "7D"), ("30d", "30D"), ("90d", "90D"), ("qtd", "QTD"),
          ("ytd", "YTD"), ("1y", "1Y")]
BLOCKS = [("all", "All day"), ("overnight", "Overnight"),
          ("morning", "Morning"), ("solar", "Solar hours"),
          ("evening", "Evening")]
BLOCK_HOURS = {"overnight": (22, 6), "morning": (6, 9), "solar": (9, 17),
               "evening": (17, 22)}
BLOCK_LABELS = {"all": "all day", "overnight": "overnight (22:00–06:00)",
                "morning": "morning (06:00–09:00)",
                "solar": "solar hours (09:00–17:00)",
                "evening": "evening (17:00–22:00)"}
FUELS = [("coal", "Coal"), ("gas", "Gas"), ("hydro", "Hydro"),
         ("battery", "Battery")]
FUEL_DUID_TYPES = {"coal": ("Coal",), "gas": ("CCGT", "OCGT", "Gas other"),
                   "hydro": ("Water",), "battery": ("Battery Storage",)}
FUEL_TITLE = {"coal": "Coal", "gas": "Gas", "hydro": "Hydro",
              "battery": "Battery"}

CAP = 300.0
BANDS = [("$0 or below", "#24837B"), ("$0–50", "#66800B"),
         ("$50–100", "#AD8301"), ("$100–300", "#BC5215"),
         ("above $300", "#AF3029")]
THRESHOLDS = (0, 50, 100, 300)

PAPER, INK, GRID = "#FFFCF0", "#403E3C", "#E6E4D9"
UP, DOWN, TOTAL = "#AF3029", "#66800B", "#403E3C"
THIS, PRIOR = "#AF3029", "#6F6E69"

CSS = """
.pyoy { padding: 8px 24px 24px; }
.pyoy .sub, .pyoy .note { color:#878580; font-size:12px; margin:6px 0; }
.pyoy .note { line-height:1.45; }
.pyoy table.summ { border-collapse:collapse; font-size:13px; margin:10px 0;
                   font-variant-numeric: tabular-nums; }
.pyoy table.summ th { color:#878580; font-weight:500; font-size:11px;
                      text-align:right; padding:4px 12px;
                      border-bottom:1px solid #e6e4d9; }
.pyoy table.summ td { text-align:right; padding:4px 12px;
                      border-bottom:1px solid #e6e4d9; }
.pyoy table.summ td:first-child { text-align:left; }
.pyoy .chart { margin-top:14px; }
.pyoy .placeholder { padding:40px; text-align:center; color:#878580; }
@media (max-width:700px) { .pyoy table.summ { font-size:11px; }
  .pyoy table.summ th, .pyoy table.summ td { padding:3px 5px; } }
"""


# ---------------------------------------------------------------- helpers
def default_fuel(region: str) -> str:
    return {"SA1": "gas", "TAS1": "hydro"}.get(region, "coal")


def block_slots(block: str) -> list[float]:
    """Slot-end hours (0.5..24) of slots whose start hour is in the block."""
    allslots = [round(0.5 * i, 1) for i in range(1, 49)]
    if block not in BLOCK_HOURS:
        return allslots
    lo, hi = BLOCK_HOURS[block]
    out = []
    for x in allslots:
        start = int(x - 0.5)
        inside = (lo <= start < hi) if lo < hi else (start >= lo or start < hi)
        if inside:
            out.append(x)
    return out


def block_hours(block: str) -> list[int]:
    return sorted({int(x - 0.5) for x in block_slots(block)})


def _now() -> pd.Timestamp:
    return pd.Timestamp(datetime.now(demand_tod.NEM_TZ).replace(tzinfo=None))


def custom_window(start, end, now: pd.Timestamp | None = None):
    """(s, e) for a custom range, or None when the dates are missing,
    malformed, reversed, start in the future, or span over 366 days. The
    window runs from start 00:00 to the day after end 00:00, capped at now."""
    now = now if now is not None else _now()
    try:
        s = pd.Timestamp(datetime.strptime(str(start), "%Y-%m-%d"))
        d_end = pd.Timestamp(datetime.strptime(str(end), "%Y-%m-%d"))
    except (ValueError, TypeError):
        return None
    if d_end < s or (d_end - s).days + 1 > 366 or s >= now:
        return None
    return s, min(d_end + pd.Timedelta(days=1), now)


def windows(range_slug: str, now: pd.Timestamp | None = None,
            start=None, end=None):
    """((s, e), (ps, pe), label); adds quarter-to-date and custom to
    demand_tod's set. An unusable custom range falls back to 30 days."""
    if range_slug == "custom":
        w = custom_window(start, end, now)
        if w is None:
            return demand_tod.windows("30d", now)
        wk = pd.Timedelta(weeks=52)
        return w, (w[0] - wk, w[1] - wk), "custom range"
    if range_slug != "qtd":
        return demand_tod.windows(range_slug, now)
    now = now if now is not None else _now()
    s = pd.Timestamp(year=now.year, month=3 * ((now.month - 1) // 3) + 1,
                     day=1)
    wk = pd.Timedelta(weeks=52)
    return (s, now), (s - wk, now - wk), "quarter to date"


def weighted(p: pd.DataFrame, w: pd.DataFrame) -> pd.Series:
    """Row-wise weighted mean across region columns."""
    w = w[p.columns].where(p.notna())
    return (p * w).sum(axis=1) / w.sum(axis=1)


def need_and_met(cur: pd.DataFrame, pri: pd.DataFrame, block: str,
                 region: str) -> dict:
    """Change (this period minus a year earlier) in mean MW over the block."""
    keep = [x for x in block_slots(block) if x in cur.index]
    d = (cur.loc[keep] - pri.loc[keep]).mean()
    need = [("Demand", d["op"] + d["roof"]), ("Battery charging", d["chg"]),
            ("Pumping", d["pump"]),
            # The label follows the sign: a fall adds to what is left
            # ("Less wind", positive bar), a rise subtracts ("More wind").
            ("Less wind" if d["wind"] <= 0 else "More wind", -d["wind"]),
            ("Less utility solar" if d["solar"] <= 0 else "More utility solar",
             -d["solar"]),
            ("Less rooftop solar" if d["roof"] <= 0 else "More rooftop solar",
             -d["roof"])]
    total = float(sum(v for _, v in need))
    met = [("Coal", d["coal"]), ("Gas", d["gas"]), ("Hydro", d["hydro"]),
           ("Battery discharge", d["dis"])]
    rest = total - sum(v for _, v in met)
    met.append(("Other" if region == "NEM" else "Net imports and other", rest))
    return {"need": [(k, float(v)) for k, v in need], "total": total,
            "met": [(k, float(v)) for k, v in met]}


# ------------------------------------------------------------------- data
def _q(db: str, sql: str, params: list | None = None) -> pd.DataFrame:
    conn = duckdb.connect(db, read_only=True)
    try:
        return conn.execute(sql, params or []).df()
    finally:
        conn.close()


def _regions(region: str) -> list[str]:
    return list(demand_tod.MAINLAND) if region == "NEM" else [region]


def _rin(region: str) -> str:
    return demand_tod._in(region)


_X5 = ("(hour(p.settlementdate - interval 5 minute) + CASE WHEN "
       "minute(p.settlementdate - interval 5 minute) >= 30 THEN 1.0 "
       "ELSE 0.5 END)")
_X30 = ("(hour(d.settlementdate - interval 30 minute) + CASE WHEN "
        "minute(d.settlementdate - interval 30 minute) >= 30 THEN 1.0 "
        "ELSE 0.5 END)")


def load_price_profile(region: str, s, e) -> pd.Series:
    """Mean of LEAST(rrp, 300) per slot (48 values); NEM demand-weighted."""
    rin = _rin(region)
    pr = _q(AEMO_DB, f"""SELECT p.regionid r, {_X5} x, AVG(LEAST(p.rrp, {CAP})) v
        FROM prices5 p WHERE p.regionid IN {rin} AND p.settlementdate > ?
        AND p.settlementdate <= ? GROUP BY 1, 2""", [s, e])
    dm = _q(AEMO_DB, f"""SELECT d.regionid r, {_X30} x, AVG(d.demand) v
        FROM demand30 d WHERE d.regionid IN {rin} AND d.settlementdate > ?
        AND d.settlementdate <= ? GROUP BY 1, 2""", [s, e])
    p = pr.pivot(index="x", columns="r", values="v").reindex(
        [round(0.5 * i, 1) for i in range(1, 49)])
    w = dm.pivot(index="x", columns="r", values="v").reindex(p.index)
    return weighted(p, w.reindex(columns=p.columns).fillna(0.0)) \
        if region == "NEM" else p.iloc[:, 0]


def load_summary(region: str, s, e) -> dict:
    """Average price, capped average, % at or below 0, % above 300 over the
    whole window; NEM weighted by each region's mean operational demand."""
    rin = _rin(region)
    st = _q(AEMO_DB, f"""SELECT regionid r, AVG(rrp) avg, AVG(LEAST(rrp, {CAP}))
        cap, AVG(CASE WHEN rrp <= 0 THEN 100.0 ELSE 0 END) le0,
        AVG(CASE WHEN rrp > {CAP} THEN 100.0 ELSE 0 END) gt
        FROM prices5 WHERE regionid IN {rin} AND settlementdate > ?
        AND settlementdate <= ? GROUP BY 1""", [s, e]).set_index("r")
    dm = _q(AEMO_DB, f"""SELECT regionid r, AVG(demand) w FROM demand30
        WHERE regionid IN {rin} AND settlementdate > ? AND settlementdate <= ?
        GROUP BY 1""", [s, e]).set_index("r")["w"]
    if st.empty:
        return {k: float("nan") for k in ("avg", "cap", "le0", "gt")}
    w = dm.reindex(st.index).fillna(0.0)
    if w.sum() == 0:
        w[:] = 1.0
    return {k: float((st[k] * w).sum() / w.sum())
            for k in ("avg", "cap", "le0", "gt")}


_GEN_GROUPS = {"Wind": "wind", "Solar": "solar", "Coal": "coal",
               "CCGT": "gas", "OCGT": "gas", "Gas other": "gas",
               "Water": "hydro"}


def load_generation(region: str, s, e) -> pd.DataFrame:
    """48 rows indexed by slot-end hour: wind, solar, coal, gas, hydro (mean
    over the window of the per-interval sum across DUIDs)."""
    rin = _rin(region)
    cases = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in _GEN_GROUPS.items())
    fuels = ", ".join(f"'{k}'" for k in _GEN_GROUPS)
    df = _q(AEMO_DB, f"""SELECT strftime(ts, '%H:%M') slot, grp, AVG(v) v FROM (
        SELECT s.settlementdate ts, CASE d.fuel {cases} END grp,
               SUM(s.scadavalue) v
        FROM scada30 s JOIN (SELECT DISTINCT duid, region, fuel
                             FROM duid_mapping) d ON s.duid = d.duid
        WHERE d.fuel IN ({fuels}) AND d.region IN {rin}
          AND s.settlementdate >= ? AND s.settlementdate < ?
        GROUP BY 1, 2) GROUP BY 1, 2""", [s, e])
    hm = df["slot"].str.split(":").map(lambda t: int(t[0]) + int(t[1]) / 60)
    df["x"] = [24.0 if v == 0 else v for v in hm]
    out = df.pivot(index="x", columns="grp", values="v")
    out = out.reindex([round(0.5 * i, 1) for i in range(1, 49)])
    for k in ("wind", "solar", "coal", "gas", "hydro"):
        if k not in out:
            out[k] = 0.0
    return out[["wind", "solar", "coal", "gas", "hydro"]].fillna(0.0)


def load_frame(region: str, s, e) -> pd.DataFrame:
    c = demand_tod.load_components(region, s, e)[["op", "roof", "chg", "pump", "dis"]]
    c.index = c.index.astype(float).round(1)
    return c.join(load_generation(region, s, e), how="outer")


_OFFER_CACHE: dict = {}
OFFER_TTL = 900.0


def _offer_sql(region: str, fuel: str, block: str) -> str:
    def off(t):
        terms = " + ".join(f"CASE WHEN b.priceband{k} <= {t} THEN "
                           f"v.bandavail{k} ELSE 0 END" for k in range(1, 11))
        return f"LEAST(v.maxavail, {terms})"
    types = ", ".join(f"'{t}'" for t in FUEL_DUID_TYPES[fuel])
    hrs = ", ".join(str(h) for h in block_hours(block))
    cols = ", ".join(f"{off(t)} AS o{t}" for t in THRESHOLDS)
    return f"""
    SELECT AVG(o0) a0, AVG(o50) a50, AVG(o100) a100, AVG(o300) a300,
           AVG(mx) mx FROM (
      SELECT v.settlementdate ts, SUM(o0) o0, SUM(o50) o50, SUM(o100) o100,
             SUM(o300) o300, SUM(mx) mx FROM (
        SELECT v.settlementdate, v.duid, v.maxavail mx, {cols}
        FROM bid_volume5 v
        JOIN (SELECT DISTINCT duid, region, fuel FROM a.duid_mapping) d
          ON v.duid = d.duid
        JOIN bid_price_bands b ON b.duid = v.duid AND b.direction = v.direction
         AND b.settlementdate =
             cast(v.settlementdate - interval '4 hours 5 minutes' AS date)
        WHERE v.direction = 'GEN' AND d.fuel IN ({types})
          AND d.region IN {_rin(region)}
          AND v.settlementdate > ? AND v.settlementdate <= ?
          AND hour(v.settlementdate - interval 5 minute) IN ({hrs})
      ) v GROUP BY 1) GROUP BY ALL"""


_ATTACH_LOCK = threading.Lock()


def _offers_one(region, fuel, block, s, e) -> list[float] | None:
    # Connections to one file share a database inside a worker, so two visitors
    # would both ATTACH to it and one would fail.
    with _ATTACH_LOCK:
        conn = duckdb.connect(BIDS_DB, read_only=True)
        try:
            conn.execute(f"ATTACH IF NOT EXISTS '{AEMO_DB}' AS a (READ_ONLY)")
            r = conn.execute(_offer_sql(region, fuel, block), [s, e]).fetchone()
        finally:
            conn.close()
    if r is None or r[0] is None:
        return None
    a0, a50, a100, a300, mx = [float(v) for v in r]
    return [a0, a50 - a0, a100 - a50, a300 - a100, mx - a300]


def load_offers(region, fuel, block, s, e) -> list[float] | None:
    """Mean MW offered in each of the five bands; cached for 15 minutes."""
    key = (region, fuel, block, pd.Timestamp(s).date(), pd.Timestamp(e).date())
    hit = _OFFER_CACHE.get(key)
    if hit and time.time() - hit[0] < OFFER_TTL:
        return hit[1]
    val = _offers_one(region, fuel, block, s, e)
    _OFFER_CACHE[key] = (time.time(), val)
    return val


# ----------------------------------------------------------------- figures
def _layout(fig, title: str, height: int):
    fig.update_layout(
        title=dict(text=title, x=0.01, xanchor="left",
                   font=dict(size=14, color=INK)),
        paper_bgcolor=PAPER, plot_bgcolor=PAPER, height=height,
        font=dict(family="Inter, -apple-system, sans-serif", size=12,
                  color=INK),
        margin=dict(l=70, r=24, t=90, b=60),
        legend=dict(bgcolor="rgba(0,0,0,0)", borderwidth=0,
                    orientation="h", y=1.0, yanchor="bottom", x=0.01))
    fig.update_xaxes(showgrid=False, zeroline=False)
    fig.update_yaxes(gridcolor=GRID, gridwidth=0.5, zeroline=True,
                     zerolinecolor=GRID)


def _fmt_d(ts, year=False):
    return f"{ts.day} {ts.strftime('%b')}" + (f" {ts.year}" if year else "")


def date_span(s, e) -> str:
    if s.year == e.year:
        return f"{_fmt_d(s)}–{_fmt_d(e, True)}"
    return f"{_fmt_d(s, True)}–{_fmt_d(e, True)}"


def _shade(fig, block: str):
    if block not in BLOCK_HOURS:
        return
    lo, hi = BLOCK_HOURS[block]
    spans = [(lo, hi)] if lo < hi else [(0, hi), (lo, 24)]
    for a, b in spans:
        fig.add_vrect(x0=a, x1=b, fillcolor="#E6E4D9", opacity=0.5,
                      line_width=0, layer="below")


def price_figure(cur: pd.Series, pri: pd.Series, block: str, title: str,
                 avgs: tuple | None = None):
    """avgs = (this period, a year earlier) average price over the whole
    window with prices above $300 counted as $300, the same basis as the
    lines; shown in the legend labels."""
    fig = go.Figure()
    _shade(fig, block)

    def _name(base, v):
        return base if v is None or pd.isna(v) else f"{base}, average ${v:,.0f}"
    a_cur, a_pri = avgs if avgs else (None, None)
    for ser, base, avg, col, w in [(cur, "This period", a_cur, THIS, 2.6),
                                   (pri, "A year earlier", a_pri, PRIOR, 2.2)]:
        fig.add_trace(go.Scatter(
            x=ser.index, y=ser.values, mode="lines", name=_name(base, avg),
            line=dict(color=col, width=w),
            hovertemplate=base + ": $%{y:,.0f}/MWh<extra></extra>"))
    _layout(fig, title, 460)
    fig.update_layout(hovermode="x unified", legend=dict(font=dict(size=15),
                                  entrywidth=290, entrywidthmode="pixels"))
    fig.update_xaxes(range=[0, 24], tickvals=list(range(0, 25, 3)),
                     ticktext=[f"{h:02d}:00" for h in range(0, 25, 3)])
    fig.update_yaxes(title=dict(text="$/MWh, capped at $300",
                                font=dict(size=11, color="#878580")),
                     tickprefix="$", tickformat=",.0f")
    return fig


def _signed(v: float) -> str:
    return f"{v:+,.0f}".replace("-", "−") if round(v) != 0 else "0"


def _wrap(label: str, n: int = 16) -> str:
    words, lines, cur = label.split(), [], ""
    for w in words:
        if cur and len(cur) + 1 + len(w) > n:
            lines.append(cur)
            cur = w
        else:
            cur = f"{cur} {w}".strip()
    return "<br>".join(lines + [cur])


def change_figure(nm: dict, title: str):
    fig = make_subplots(rows=1, cols=2, shared_yaxes=True,
                        subplot_titles=("What had to be met",
                                        "How it was met"),
                        horizontal_spacing=0.04, column_widths=[0.5, 0.5])
    total_lbl = "Left for coal, gas, hydro, batteries and imports"
    nx = [k for k, _ in nm["need"]] + [total_lbl]
    ny = [v for _, v in nm["need"]] + [nm["total"]]
    fig.add_trace(go.Waterfall(
        x=[_wrap(k) for k in nx], y=ny,
        measure=["relative"] * len(nm["need"]) + ["total"],
        text=[_signed(v) for v in ny], textposition="outside",
        increasing=dict(marker=dict(color=UP)),
        decreasing=dict(marker=dict(color=DOWN)),
        totals=dict(marker=dict(color=TOTAL)),
        connector=dict(line=dict(color="#878580", width=1)),
        hovertemplate="%{x}: %{y:+,.0f} MW<extra></extra>",
        showlegend=False), row=1, col=1)
    mx = [k for k, _ in nm["met"]]
    my = [v for _, v in nm["met"]]
    fig.add_trace(go.Bar(
        x=[_wrap(k) for k in mx], y=my,
        marker=dict(color=[UP if v >= 0 else DOWN for v in my]),
        text=[_signed(v) for v in my], textposition="outside",
        hovertemplate="%{x}: %{y:+,.0f} MW<extra></extra>",
        showlegend=False), row=1, col=2)
    _layout(fig, title, 520)
    fig.update_yaxes(title=dict(text="Change in average MW",
                                font=dict(size=11, color="#878580")),
                     tickformat="+,.0f", row=1, col=1)
    fig.update_xaxes(tickfont=dict(size=11))
    fig.update_layout(margin=dict(l=70, r=24, t=110, b=90))
    return fig


def offers_figure(prior: list[float], cur: list[float], title: str):
    fig = go.Figure()
    cats = ["A year earlier", "This period"]
    for i, (name, col) in enumerate(BANDS):
        vals = [prior[i], cur[i]]
        tots = [sum(prior), sum(cur)]
        txt = [f"{v:,.0f}" if t and v / t >= 0.04 else ""
               for v, t in zip(vals, tots)]
        fig.add_trace(go.Bar(
            x=cats, y=vals, name=name, marker=dict(color=col), text=txt,
            textposition="inside", textfont=dict(color="#FFFCF0", size=12),
            hovertemplate=name + ": %{y:,.0f} MW<extra></extra>"))
    _layout(fig, title, 480)
    fig.update_layout(barmode="stack", bargap=0.5)
    fig.update_yaxes(title=dict(text="Mean MW offered",
                                font=dict(size=11, color="#878580")),
                     tickformat=",.0f")
    return fig


# -------------------------------------------------------------------- html
def _script(div_id: str, fig) -> str:
    cfg = json.dumps({"displaylogo": False, "responsive": True})
    return (f'<script>(function(){{var f={fig.to_json()};'
            f'Plotly.newPlot("{div_id}",f.data,f.layout,{cfg});}})();'
            f'</script>')


def _money(v):
    return "–" if pd.isna(v) else ("−$" if v < 0 else "$") + f"{abs(v):,.2f}"


def _dmoney(v):
    return "–" if pd.isna(v) else ("−$" if v < 0 else "+$") + f"{abs(v):,.2f}"


def summary_table(cur: dict, pri: dict) -> str:
    cols = [("avg", "Average price $/MWh", _money, _dmoney),
            ("cap", "Average, prices above $300 counted as $300 $/MWh",
             _money, _dmoney),
            ("le0", "Intervals at or below $0, %",
             lambda v: "–" if pd.isna(v) else f"{v:.1f}%",
             lambda v: "–" if pd.isna(v) else f"{v:+.1f} pp".replace("-", "−")),
            ("gt", "Intervals above $300, %",
             lambda v: "–" if pd.isna(v) else f"{v:.1f}%",
             lambda v: "–" if pd.isna(v) else f"{v:+.1f} pp".replace("-", "−"))]
    head = "<tr><th></th>" + "".join(f"<th>{c[1]}</th>" for c in cols) + "</tr>"
    rows = [("This period", [c[2](cur[c[0]]) for c in cols]),
            ("A year earlier", [c[2](pri[c[0]]) for c in cols]),
            ("Change", [c[3](cur[c[0]] - pri[c[0]]) for c in cols])]
    body = "".join(f"<tr><td>{n}</td>" + "".join(f"<td>{v}</td>" for v in vs)
                   + "</tr>" for n, vs in rows)
    return f'<table class="summ">{head}{body}</table>'


def content_html(region: str, range_slug: str, block: str, fuel: str,
                 start: str = "", end: str = "") -> str:
    (s, e), (ps, pe), range_label = windows(range_slug, None, start, end)
    rlabel = REGION_LABELS.get(region, region)
    blabel = BLOCK_LABELS[block]
    dates = date_span(s, e - pd.Timedelta(seconds=1))
    with ThreadPoolExecutor(max_workers=6) as ex:
        f_prof = [ex.submit(load_price_profile, region, a, b)
                  for a, b in ((s, e), (ps, pe))]
        f_sum = [ex.submit(load_summary, region, a, b)
                 for a, b in ((s, e), (ps, pe))]
        f_frm = [ex.submit(load_frame, region, a, b)
                 for a, b in ((s, e), (ps, pe))]
        # One worker: ATTACH of the aemo db clashes across threads.
        f_off = ex.submit(lambda: [load_offers(region, fuel, block, a, b)
                                   for a, b in ((s, e), (ps, pe))])
        prof = [f.result() for f in f_prof]
        summ = [f.result() for f in f_sum]
        frm = [f.result() for f in f_frm]
        off = f_off.result()
    stamp = int(datetime.now().timestamp() * 1000)
    how = ("the same calendar days a year earlier" if range_slug == "ytd"
           else "the same days a year earlier (52 weeks back)")
    parts = [f'<div class="sub">{rlabel} · {range_label} ({dates}) against '
             f'{how}</div>', summary_table(summ[0], summ[1])]

    t1 = (f"Average spot price by time of day, {rlabel}, {dates} and a year "
          f"earlier (prices above $300 counted as $300)")
    d1 = f"pyoy-price-{stamp}"
    parts.append(f'<div class="chart" id="{d1}" style="height:460px"></div>'
                 + _script(d1, price_figure(prof[0], prof[1], block, t1,
                                          avgs=(summ[0]["cap"], summ[1]["cap"]))))

    nm = need_and_met(frm[0], frm[1], block, region)
    t2 = (f"Change in average MW, {blabel}, {rlabel}, {dates} against a "
          f"year earlier")
    d2 = f"pyoy-change-{stamp}"
    parts.append(f'<div class="chart" id="{d2}" style="height:520px"></div>'
                 + _script(d2, change_figure(nm, t2)))
    parts.append('<div class="note">Demand is AEMO operational demand plus '
                 'rooftop solar output; it excludes grid battery charging and '
                 'pumping, which have their own bars. Less wind or solar adds '
                 'to what other plant has to meet; more wind or solar '
                 'subtracts from it. Home batteries are not measured: their '
                 'charging sits inside demand in the middle of the day and '
                 'their discharge lowers demand in the evening.</div>')

    if off[0] and off[1]:
        t3 = (f"{FUEL_TITLE[fuel]} capacity offered by price band, {blabel}, "
              f"{rlabel}, {dates} and a year earlier")
        d3 = f"pyoy-offers-{stamp}"
        parts.append(f'<div class="chart" id="{d3}" style="height:480px">'
                     f'</div>' + _script(d3, offers_figure(off[1], off[0], t3)))
        parts.append('<div class="note">Offer prices are as bid at the '
                     'station, before loss factors. The bar height is '
                     'offered availability.</div>')
    else:
        parts.append(f'<div class="placeholder">No {fuel} offers for '
                     f'{rlabel} in these windows.</div>')
    return f'<div class="pyoy">{"".join(parts)}</div>'
