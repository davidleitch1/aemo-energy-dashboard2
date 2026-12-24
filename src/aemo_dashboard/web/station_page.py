"""The parts of the station page beyond output and price: loss factors, outages,
network limits and offers, for one unit or every unit of a station.

/station-analysis shows them under the output chart. Outages, network limits and
offers load as separate requests, so one slow or failed source does not hold up
or break the page.

Money: a unit is paid MWh x distribution loss factor x transmission loss factor
x regional price. Everywhere else the dashboard shows MWh x regional price; here
both are shown. Offers are made at the unit, so they are divided by the
transmission loss factor before being compared with regional prices.
"""
from __future__ import annotations

import os

import duckdb
import pandas as pd
import plotly.graph_objects as go

try:                       # tests import aemo_dashboard.web.station_page
    from . import network, pasa_data
    from .half_hour_prices import price_source
    from .price_yoy import BANDS, THRESHOLDS
except ImportError:        # uvicorn runs `app:app` from this directory
    import network
    import pasa_data
    from half_hour_prices import price_source
    from price_yoy import BANDS, THRESHOLDS

DATA_DIR = "/Users/davidleitch/aemo_production/data"
AEMO_DB = os.environ.get("AEMO_DB_PATH", f"{DATA_DIR}/aemo_readonly.duckdb")
BIDS_DB = os.environ.get("BIDS_DUCKDB_PATH", f"{DATA_DIR}/bids_readonly.duckdb")
LOSS_PATH = os.environ.get("LOSS_FACTORS_PATH", f"{DATA_DIR}/loss_factors.parquet")

SECTIONS = [("outages", "Outages"), ("network", "Network limits and curtailment"),
            ("offers", "Offers")]
UNIT_COLORS = ["#205EA6", "#BC5215", "#66800B", "#5E409D", "#AD8301", "#24837B",
               "#AF3029", "#A02F6F"]
CONSTRAINT_ROWS = 10
DASH = "–"

esc, table = network.esc, network.table_html


def _q(sql: str, params: list | None = None, db: str = AEMO_DB) -> pd.DataFrame:
    conn = duckdb.connect(db, read_only=True)
    try:
        return conn.execute(sql, params or []).df()
    finally:
        conn.close()


def _in(duids: list[str]) -> str:
    return ", ".join("?" * len(duids))


def num(v, nd: int = 0) -> str:
    return DASH if v is None or pd.isna(v) else f"{v:,.{nd}f}"


def card(title: str, body: str, source: str = "AEMO") -> str:
    return (f'<div class="card netw station-card"><h3>{title}</h3>{body}'
            f'<div class="sub" style="text-align:right;font-style:italic;font-size:10px">'
            f'Data: {source} &middot; plot: ITK</div></div>')


# ------------------------------------------------------------ loss factors

def load_factors(duids: list[str]) -> pd.DataFrame:
    """Rows of the weekly loss factor file for these units (empty without it)."""
    cols = ["duid", "dispatch_type", "connection_point", "start_date", "end_date",
            "tlf_gen", "tlf_load", "dlf"]
    if not duids or not os.path.exists(LOSS_PATH):
        return pd.DataFrame(columns=cols)
    conn = duckdb.connect()
    try:
        return conn.execute(f"SELECT {', '.join(cols)} FROM read_parquet(?) "
                            f"WHERE duid IN ({_in(duids)}) ORDER BY duid, start_date",
                            [LOSS_PATH, *duids]).df()
    finally:
        conn.close()


def fy_start(ts) -> pd.Timestamp:
    ts = pd.Timestamp(ts)
    return pd.Timestamp(ts.year if ts.month >= 7 else ts.year - 1, 7, 1)


def fy_label(start: pd.Timestamp) -> str:
    return f"{start.year}–{(start.year + 1) % 100:02d}"


def factor_at(f: pd.DataFrame, duid: str, ts, col: str = "tlf_gen") -> float:
    """Combined (transmission x distribution) factor for a unit on a date."""
    ts = pd.Timestamp(ts)
    r = f[(f["duid"] == duid) & (f["start_date"] <= ts) & (f["end_date"] > ts)]
    return float(r[col].iloc[-1] * r["dlf"].iloc[-1]) if len(r) else float("nan")


def unit_results(duids: list[str], s_ts, e_ts, gen_table: str,
                 price_table: str) -> pd.DataFrame:
    """Per unit: energy out and in, their value at the regional price, and after
    losses with the factor in force in each interval. `covered` is the share of
    the energy that had a factor."""
    hours = "0.5" if gen_table == "generation_30min" else "(5.0/60)"
    loss = (f"(SELECT * FROM read_parquet('{LOSS_PATH}'))" if os.path.exists(LOSS_PATH) else
            "(SELECT NULL::VARCHAR duid, NULL::TIMESTAMP start_date, NULL::TIMESTAMP end_date, "
            "NULL::DOUBLE tlf_gen, NULL::DOUBLE tlf_load, NULL::DOUBLE dlf)")
    df = _q(f"""
        SELECT m.duid, ANY_VALUE(m.region) AS region, ANY_VALUE(m.fuel) AS fuel,
               ANY_VALUE(m.capacity_mw) AS capacity_mw,
               COALESCE(SUM(o.up), 0) AS out_mwh, COALESCE(SUM(o.down), 0) AS in_mwh,
               COALESCE(SUM(o.up * o.rrp), 0) AS out_rev,
               COALESCE(SUM(o.down * o.rrp), 0) AS in_cost,
               SUM(o.up * o.rrp * l.tlf_gen * l.dlf) AS out_rev_net,
               SUM(o.down * o.rrp * l.tlf_load * l.dlf) AS in_cost_net,
               SUM(CASE WHEN l.duid IS NOT NULL THEN o.up + o.down END)
                 / NULLIF(SUM(o.up + o.down), 0) AS covered
          FROM duid_mapping m
          LEFT JOIN (
              SELECT g.duid, g.settlementdate AS ts, COALESCE(p.rrp, 0) AS rrp,
                     GREATEST(g.scadavalue, 0) * {hours} AS up,
                     GREATEST(-g.scadavalue, 0) * {hours} AS down
                FROM {gen_table} g
                JOIN duid_mapping d ON d.duid = g.duid
                LEFT JOIN {price_source(price_table)} p
                  ON p.settlementdate = g.settlementdate AND p.regionid = d.region
               WHERE g.duid IN ({_in(duids)})
                 AND g.settlementdate >= ? AND g.settlementdate < ?) o ON o.duid = m.duid
          LEFT JOIN {loss} l
            ON l.duid = o.duid AND o.ts > l.start_date AND o.ts <= l.end_date
         WHERE m.duid IN ({_in(duids)})
         GROUP BY m.duid ORDER BY m.duid""", [*duids, s_ts, e_ts, *duids])
    return df


def _per(a, b):
    return a / b if b else float("nan")


def factor_history(f: pd.DataFrame, duids: list[str], batteries: bool, today) -> str:
    """Units down, financial years across. Units with the same factors every year
    (one connection point) share a row."""
    this = fy_start(today)
    years = [this - pd.DateOffset(years=k) for k in range(5, -1, -1)]
    lines: dict[tuple, list[str]] = {}
    for d in duids:
        for col, what in ([("tlf_gen", "discharging"), ("tlf_load", "charging")] if batteries
                          else [("tlf_gen", "")]):
            # read at the end of the year: a unit may connect part-way through it
            vals = tuple(factor_at(f, d, min(y + pd.DateOffset(years=1, days=-1),
                                             pd.Timestamp(today)), col) for y in years)
            if any(v == v for v in vals):
                lines.setdefault((what, tuple(num(v, 4) for v in vals)), []).append(d)
    if not lines:
        return '<div class="sub">AEMO has not published a loss factor for this unit yet.</div>'
    rows = [[esc(", ".join(ds)) + (f' <span class="muted">{what}</span>' if what else ""), *vals]
            for (what, vals), ds in lines.items()]
    return table([("Loss factor by financial year", False)]
                 + [(fy_label(y), True) for y in years], rows)


def units_html(duids: list[str], is_battery: bool, s_ts, e_ts, gen_table: str,
               price_table: str, range_slug: str, range_label: str) -> str:
    """Result per unit at the regional price and after losses, then the factors."""
    r = unit_results(duids, s_ts, e_ts, gen_table, price_table)
    f = load_factors(duids)
    today = pasa_data.nem_now()
    pumps = set(f.loc[f["dispatch_type"] == "LOAD", "duid"])
    now = {d: factor_at(f, d, today) for d in duids}
    now_in = {d: factor_at(f, d, today, "tlf_load") for d in duids}
    many = len(r) > 1

    def name(d):
        return (network.link(f"/station-analysis?duid={d}&range={range_slug}", d) if many
                else esc(d)) + (' <span class="muted">pump</span>' if d in pumps else "")

    rows = []
    if is_battery:
        head = [("Unit", False), ("Discharged GWh", True), ("Revenue $M", True),
                ("Charged GWh", True), ("Cost $M", True), ("Margin $M", True),
                ("Factor out", True), ("Factor in", True), ("Margin after losses $M", True)]

        def line(label, x, lo, li):
            net = x["out_rev_net"] - x["in_cost_net"]
            return [label, num(x["out_mwh"] / 1e3, 1), num(x["out_rev"] / 1e6, 2),
                    num(x["in_mwh"] / 1e3, 1), num(x["in_cost"] / 1e6, 2),
                    num((x["out_rev"] - x["in_cost"]) / 1e6, 2), lo, li, num(net / 1e6, 2)]
        for _, x in r.iterrows():
            rows.append(line(name(x["duid"]), x, num(now[x["duid"]], 4), num(now_in[x["duid"]], 4)))
    else:
        head = [("Unit", False), ("Capacity MW", True), ("GWh", True), ("Revenue $M", True),
                ("$/MWh", True), ("Loss factor", True), ("Revenue after losses $M", True),
                ("$/MWh after losses", True)]

        def line(label, x, lo):
            return [label, num(x["capacity_mw"]), num(x["out_mwh"] / 1e3, 1),
                    num(x["out_rev"] / 1e6, 1), num(_per(x["out_rev"], x["out_mwh"]), 1), lo,
                    num(x["out_rev_net"] / 1e6, 1), num(_per(x["out_rev_net"], x["out_mwh"]), 1)]
        for _, x in r.iterrows():
            rows.append(line(name(x["duid"]), x, num(now[x["duid"]], 4)))
    if many:
        cols = ["capacity_mw", "out_mwh", "in_mwh", "out_rev", "in_cost"]
        tot = r[cols].sum()
        for c, base in (("out_rev_net", "out_mwh"), ("in_cost_net", "in_mwh")):
            # a unit that ran without a factor leaves the total unknown, not short
            known = r[c].notna() | (r[base] == 0)
            tot[c] = r[c].sum() if known.all() else float("nan")
        rows.append(["<b>Total</b>"] + [f"<b>{v}</b>" if v else v for v in (
            line("", tot, "", "") if is_battery else line("", tot, ""))[1:]])
    notes = ["Revenue is output times the regional price. After losses it is also multiplied by "
             "the loss factor in force at the time: at 0.95, a unit is paid for 95% of its output."]
    if pumps:
        notes.append("Pumps use energy: their GWh is energy bought and their revenue is its cost.")
    short = r[(r["covered"] < 0.999) & (r["out_mwh"] + r["in_mwh"] > 0)]
    none = [d for d in r.loc[r["out_rev_net"].isna() & (r["out_mwh"] > 0), "duid"]]
    if none:
        notes.append(f"No loss factor published yet for {', '.join(none)}.")
    elif len(short):
        notes.append("Part of the period has no published factor, so the after-loss figures "
                     f"leave some output out for {', '.join(short['duid'])}.")
    if (f["dlf"] != 1).any():
        notes.append("The factor includes the distribution loss factor.")
    return card(f"Result by unit and loss factors &middot; {range_label}",
                table(head, rows) + f'<div class="sub">{esc(" ".join(notes))}</div>'
                + '<div style="height:10px"></div>'
                + factor_history(f, duids, is_battery, today))


# ---------------------------------------------------------------- outages

def outage_threshold(units: pd.DataFrame) -> float:
    """Ignore reductions under a tenth of the smallest unit (never under 5 MW)."""
    return max(5.0, 0.1 * float(units["capacity_mw"].min()))


def outages_ahead(units: pd.DataFrame, mt: pd.DataFrame, threshold: float,
                  today: pd.Timestamp) -> pd.DataFrame:
    """Outages in AEMO's medium-term plan that have not finished, first due first."""
    if mt is None or mt.empty:
        return pd.DataFrame()
    e = pasa_data.episodes(pasa_data.outage_days(mt[mt["DUID"].isin(units["duid"])],
                                                 units, threshold))
    if e.empty:
        return e
    e["open"] = e["end"] >= mt["DAY"].max() - pd.Timedelta(days=7)
    return e[e["end"] >= today.normalize()].sort_values(["start", "duid"]).reset_index(drop=True)


def unavailable_daily(duids: list[str], s_ts, e_ts) -> pd.DataFrame:
    """Mean MW per day that each unit did not offer as available."""
    v = _q(f"""SELECT CAST(settlementdate - INTERVAL 5 MINUTE AS DATE) AS day, duid,
                      AVG(maxavail) AS avail
                 FROM bid_volume5
                WHERE duid IN ({_in(duids)}) AND direction = 'GEN'
                  AND settlementdate > ? AND settlementdate <= ?
                GROUP BY ALL""", [*duids, s_ts, e_ts], db=BIDS_DB)
    cap = _q(f"SELECT duid, capacity_mw FROM duid_mapping WHERE duid IN ({_in(duids)})", duids)
    v = v.merge(cap, on="duid")
    v["out"] = (v["capacity_mw"] - v["avail"]).clip(lower=0)
    return v.pivot_table(index="day", columns="duid", values="out", aggfunc="mean").sort_index()


def outages_html(duids: list[str], units: pd.DataFrame, data, s_ts, e_ts,
                 range_slug: str, range_label: str) -> str:
    """`units`: these units' rows of the scheduled plant list. `data`: the PASA
    frames (short-term, units, medium-term, mothballed) or None."""
    mine = units[units["duid"].isin(duids)]
    if mine.empty:             # the page leaves this card out for other fuels
        return '<div class="sub">AEMO’s outage plans here cover coal, gas and hydro units.</div>'
    thr = outage_threshold(mine)
    now = pasa_data.nem_now()
    parts = []
    if data is None:
        parts.append('<div class="sub">AEMO’s outage plans could not be read.</div>')
    else:
        st, active, mt, moth = data
        if len(moth):
            m = moth[moth["duid"].isin(duids)]
            if len(m):
                parts.append(f'<div class="sub">{esc(pasa_data.mothballed_note(m))}</div>')
        cur = pasa_data.current_outages(st, active[active["duid"].isin(duids)], thr)
        if len(cur):
            text = "; ".join(f'{r.duid} {r.mw_out:,.0f} MW of {r.capacity_mw:,.0f} MW'
                             for r in cur.itertuples())
            parts.append(f'<div class="lead">Out now: {esc(text)}</div>')
        else:
            parts.append('<div class="lead">No unit is out now.</div>')
        e = outages_ahead(mine, mt, thr, now)
        rows = [[esc(r.duid), f"{r.start:%d %b %Y}",
                 "no return date" if r.open else f"{r.return_date:%d %b %Y}",
                 num((r.return_date - r.start).days) if not r.open else DASH,
                 num(r.mw), esc(r.type)] for r in e.itertuples()]
        parts.append(table([("Unit", False), ("From", False), ("Back", False), ("Days", True),
                            ("MW out", True), ("Type", False)], rows,
                           "No outage in AEMO’s medium-term plan."))
        parts.append(f'<div class="sub">Reductions of at least {thr:,.0f} MW. An outage already '
                     'under way shows from the first day of AEMO’s latest plan, not from when it '
                     'began. How return dates have moved: '
                     + network.link("/pasa/slippage", "PASA") + '.</div>')
    un = unavailable_daily(duids, s_ts, e_ts)
    if len(un):
        fig = go.Figure()
        for i, d in enumerate(un.columns):
            fig.add_trace(go.Bar(x=un.index, y=un[d], name=d,
                                 marker=dict(color=UNIT_COLORS[i % len(UNIT_COLORS)], line_width=0),
                                 hovertemplate="%{x|%d %b %Y}: %{y:,.0f} MW<extra>" + d + "</extra>"))
        network._layout(fig, 280, barmode="stack", bargap=0, showlegend=True)
        fig.update_yaxes(title=dict(text="MW not available", font=dict(size=11)),
                         rangemode="tozero")
        parts.append(f"<h3>Capacity not offered as available &middot; {range_label}</h3>"
                     + network.plot_html(fig, 280)
                     + '<div class="sub">Daily average of capacity less the availability in the '
                       'unit’s own offers. It includes outages, partial reductions and hot-weather '
                       'limits.</div>')
    return "".join(parts)


# ---------------------------------------------------------------- network

def network_period(s_ts, e_ts) -> network.Period:
    """The page's window cut to the complete days the network summary holds."""
    meta = network.load_meta()
    last = network.last_complete_day(meta["data_through"])
    first = (pd.Timestamp(meta["data_from"]) - pd.Timedelta(minutes=5)).date()
    start, end = max(pd.Timestamp(s_ts).date(), first), min(pd.Timestamp(e_ts).date(), last)
    if end < start:
        start = end = last
    n = network.q("SELECT COALESCE(SUM(n_intervals), 0) AS n FROM intervals_daily "
                  "WHERE day BETWEEN ? AND ?", [start, end]).iloc[0]["n"]
    if not n:
        raise network.NoData("No network data in this period.")
    return network.Period(start, end, "", "90d", int(n))


def network_html(duids: list[str], fuel: str, s_ts, e_ts, range_slug: str) -> str:
    is_battery, weather = fuel == "Battery Storage", fuel in ("Wind", "Solar")
    try:
        p = network_period(s_ts, e_ts)
    except network.NoData as e:
        return f'<div class="sub">{esc(str(e))}</div>'
    slug = range_slug if range_slug in dict(network.RANGES) else "90d"
    t = network.unit_totals(p).set_index("duid").reindex(duids)
    head = [("Unit", False),
            ("% of time discharge limited" if is_battery else "% of time limited", True)]
    if is_battery:
        head.append(("% of time charge limited", True))
    if weather:                # AEMO publishes what the weather allowed for these only
        head += [("Curtailed while limited GWh", True), ("Other curtailment GWh", True),
                 ("Value while limited $M", True)]
    rows = []
    for d, x in t.iterrows():
        row = [network.link(network.unit_url(d, slug), d), num(x["pct_dis"] if x["pct_dis"] == x["pct_dis"] else 0, 1)]
        if is_battery:
            row.append(num(x["pct_chg"] if x["pct_chg"] == x["pct_chg"] else 0, 1))
        if weather:
            row += [num(x["gwh_con"], 2), num(x["gwh_other"], 2), num(x["value_m"], 2)]
        rows.append(row)
    # 'charge' on a generator is a limit that more output would ease: it does not
    # hold the unit back, so it is left out here as it is in the table above.
    only = "" if is_battery else " AND direction = 'discharge'"
    cons = network.q(f"""
        SELECT constraintid, direction, MAX(n) AS n,
               ANY_VALUE(m.area_id) AS area_id, ANY_VALUE(COALESCE(a.name, m.area_id)) AS area,
               ANY_VALUE(m.description) AS description,
               ANY_VALUE(m.definition_rule) AS definition_rule
          FROM (SELECT constraintid, duid, direction, SUM(n_intervals) AS n
                  FROM unit_constraint_daily
                 WHERE duid IN ({_in(duids)}) AND day BETWEEN ? AND ?{only} GROUP BY ALL) d
          LEFT JOIN constraint_meta m USING (constraintid)
          LEFT JOIN area a ON a.area_id = m.area_id
         GROUP BY constraintid, direction ORDER BY n DESC, constraintid, direction""", [*duids, p.start, p.end])
    crows = [[esc(c["constraintid"]),
              network.link(network.area_url(c["area_id"], slug), c["area"])
              if not network._isnan(c["area_id"]) else DASH,
              *([esc(c["direction"])] if is_battery else []),
              num(c["n"] / 12, 1), network.describe(c["description"], c["definition_rule"])]
             for _, c in cons.head(CONSTRAINT_ROWS).iterrows()]
    more = (f'<div class="sub">The {CONSTRAINT_ROWS} with the most hours, of {len(cons)}.</div>'
            if len(cons) > CONSTRAINT_ROWS else "")
    return (f'<div class="sub">{p.start:%d %b %Y} to {p.end:%d %b %Y}</div>'
            + table(head, rows)
            + '<div class="sub">Limited means a binding network constraint included the unit, not '
              'that it lost output.'
            + (" The value of curtailed output uses the regional price, with negative prices "
               "counted as zero." if weather else "") + "</div>"
            + "<h3>Constraints that limited it</h3>"
            + table([("Constraint", False), ("Area", False, "wrap260"),
                     *([("Limits", False)] if is_battery else []), ("Hours", True),
                     ("AEMO description", False)], crows,
                    "No network constraint limited it in the period.") + more)


# ----------------------------------------------------------------- offers

def offers_sql(n: int, direction: str) -> str:
    """Mean MW by hour of day in each price band, at the regional price.

    Offers to sell stack from the cheapest band up and bids to buy (charging,
    pumping) from the dearest band down; both stop at the availability offered."""
    sell = direction == "GEN"
    f = "COALESCE(l.tlf_gen, 1)" if sell else "COALESCE(l.tlf_load, 1)"
    loss = (f"LEFT JOIN read_parquet('{LOSS_PATH}') l ON l.duid = v.duid "
            "AND v.settlementdate > l.start_date AND v.settlementdate <= l.end_date"
            if os.path.exists(LOSS_PATH) else
            "LEFT JOIN (SELECT NULL::VARCHAR duid, NULL::DOUBLE tlf_gen, NULL::DOUBLE tlf_load) l "
            "ON l.duid = v.duid")
    op = "<=" if sell else ">"

    def upto(t):
        s = " + ".join(f"CASE WHEN b.priceband{k} {op} {t} * {f} THEN COALESCE(v.bandavail{k}, 0) "
                       "ELSE 0 END" for k in range(1, 11))
        return f"LEAST(COALESCE(v.maxavail, 0), {s})"
    everything = "LEAST(COALESCE(v.maxavail, 0), " + " + ".join(
        f"COALESCE(v.bandavail{k}, 0)" for k in range(1, 11)) + ")"
    cols = ", ".join(f"{upto(t)} AS o{t}" for t in THRESHOLDS)
    names = [f"o{t}" for t in THRESHOLDS] + ["mx"]
    sums, means = (", ".join(f"{fn}({c}) AS {c}" for c in names) for fn in ("SUM", "AVG"))
    return f"""
        SELECT hour(ts - INTERVAL 5 MINUTE) AS hour, {means} FROM (
          SELECT ts, {sums} FROM (
            SELECT v.settlementdate AS ts, {cols}, {everything} AS mx
              FROM bid_volume5 v
              JOIN bid_price_bands b ON b.duid = v.duid AND b.direction = v.direction
               AND b.settlementdate = CAST(v.settlementdate - INTERVAL '4 hours 5 minutes' AS DATE)
              {loss}
             WHERE v.duid IN ({", ".join("?" * n)}) AND v.direction = '{direction}'
               AND v.settlementdate > ? AND v.settlementdate <= ?)
          GROUP BY ts)
        GROUP BY 1 ORDER BY 1"""


def load_offers(duids: list[str], s, e, direction: str = "GEN") -> pd.DataFrame:
    """hour x price band (names of price_yoy.BANDS), mean MW."""
    r = _q(offers_sql(len(duids), direction), [*duids, s, e], db=BIDS_DB)
    if r.empty:
        return pd.DataFrame(columns=[b for b, _ in BANDS])
    r = r.set_index("hour")
    c = [r[f"o{t}"] for t in THRESHOLDS]
    if direction == "GEN":
        parts = [c[0], c[1] - c[0], c[2] - c[1], c[3] - c[2], r["mx"] - c[3]]
    else:
        parts = [r["mx"] - c[0], c[0] - c[1], c[1] - c[2], c[2] - c[3], c[3]]
    return pd.concat(parts, axis=1, keys=[b for b, _ in BANDS]).clip(lower=0)


def offers_window(s_ts, e_ts) -> tuple[pd.Timestamp, pd.Timestamp] | None:
    """The page's window up to the last published day of offers, at most a year."""
    r = _q("SELECT MIN(settlementdate) AS a, MAX(settlementdate) AS b FROM bid_price_bands "
           "WHERE settlementdate >= TIMESTAMP '2021-07-01'", db=BIDS_DB).iloc[0]
    if pd.isna(r["b"]):
        return None
    end = min(pd.Timestamp(e_ts), pd.Timestamp(r["b"]) + pd.Timedelta(hours=28))
    start = max(pd.Timestamp(s_ts), pd.Timestamp(r["a"]), end - pd.Timedelta(days=365))
    if end - start < pd.Timedelta(days=1):
        start = end - pd.Timedelta(days=1)
    return start, end


def offers_figure(sell: pd.DataFrame, buy: pd.DataFrame, top: float, bottom: float) -> go.Figure:
    fig = go.Figure()
    for name, color in BANDS:
        for df, sign, show in ((sell, 1, True), (buy, -1, sell.empty)):
            if df.empty:
                continue
            fig.add_trace(go.Bar(
                x=df.index, y=df[name] * sign, name=name, legendgroup=name, showlegend=show,
                marker=dict(color=color, line_width=0), customdata=df[name],
                hovertemplate="%{x}:00  %{customdata:,.0f} MW<extra>" + name + "</extra>"))
    network._layout(fig, 340, barmode="relative", bargap=0.08)
    fig.update_xaxes(tickvals=list(range(0, 24, 4)),
                     ticktext=[f"{h:02d}:00" for h in range(0, 24, 4)])
    fig.update_yaxes(title=dict(text="Mean MW", font=dict(size=11)), range=[bottom, top],
                     zeroline=not buy.empty, zerolinecolor="#878580")
    return fig


def offers_html(duids: list[str], fuel: str, s_ts, e_ts) -> str:
    w = offers_window(s_ts, e_ts)
    if w is None:
        return '<div class="sub">No offers on file.</div>'
    s, e = w
    year = pd.DateOffset(years=1)
    got = []
    for a, b in ((s - year, e - year), (s, e)):
        got.append((a, b, load_offers(duids, a, b), load_offers(duids, a, b, "LOAD")))
    if got[1][2].empty and got[1][3].empty:
        return '<div class="sub">AEMO publishes no offers for this unit in the period.</div>'
    got = [g for g in got if len(g[2]) or len(g[3])]
    top = max([g[2].sum(axis=1).max() for g in got if len(g[2])] or [0]) * 1.05
    bottom = -max([g[3].sum(axis=1).max() for g in got if len(g[3])] or [0]) * 1.05
    cells = "".join(
        f'<div><h3>{a:%d %b %Y} to {b:%d %b %Y}</h3>'
        + network.plot_html(offers_figure(sell, buy, top, bottom), 340) + "</div>"
        for a, b, sell, buy in got)
    buys = any(len(g[3]) for g in got)
    return (f'<div class="station-two">{cells}</div>'
            '<div class="sub">Average MW offered at each price, by hour of day (NEM time), up to '
            'the availability offered. Prices are at the regional reference point: each offer is '
            'divided by the unit’s transmission loss factor.'
            + (" Below zero: MW it would take when the price is in or under that band."
               if buys else "")
            + (" Wind and solar units usually offer full capacity at all hours, so this shows their "
               "prices, not what the weather allowed." if fuel in ("Wind", "Solar") else "")
            + (" Offers to the same dates a year earlier are on the left." if len(got) == 2 else "")
            + ' Interval detail: <a href="https://bids.itkservices2.com">Bids app</a>.</div>')


CSS = """
.netw.station-card { padding:14px 16px; min-height:0; }
.netw.station-card > h3:first-child { margin-top:0; }
.station-two { display:grid; grid-template-columns:repeat(auto-fit,minmax(380px,1fr)); gap:16px; }
@media (max-width: 800px) { .station-two { grid-template-columns:1fr; } }
"""
