# Dashboard and data collector — session log

Covers the NEM dashboard (FastAPI/HTMX app on .71) and the AEMO data collector. The price forecasting system keeps its own log in `itk_lp_model/docs/sessions_history.md`.

**Protocol.** Start any dashboard or collector session by reading `docs/SYSTEM.md` (how the system runs now), then the state block and the last two entries here. When a session changes how something runs, rewrite the affected part of SYSTEM.md. End it by appending an entry at the top of the log and rewriting the state block. Each entry is a handoff: what was asked, what was produced, what was decided and why, what was corrected and must not be undone, what is open.

## State now (24 Dec 2026)

- **Dashboard code:** `~/aemo-redesign` on .71 (davidleitch@192.168.68.71), branch `web-dashboard-redesign`, remote `davidleitch1/aemo-energy-dashboard2`. The whole app is one file, `src/aemo_dashboard/web/app.py` (~9,000 lines). Tests for the web app are in `tests/web/`; run with `/Users/davidleitch/aemo_production/aemo-energy-dashboard2/.venv/bin/python -m pytest tests/web -q` from the repo root.
- **Live service:** launchd job `com.itk.nem-dashboard` on port 5008, normal priority, since 24 Dec 2026. Restart after a code change with `~/tmux_files/start_dashboard.sh`; Ctrl-C in tmux `services:1` only stops a log tail. Boot and the 00:15 restart both call that script. Detail in SYSTEM.md "Services".
- **Testing a change before deploy:** run a second uvicorn from the same directory on port 5099, check it at `http://192.168.68.71:5099/...`, then kill it and restart `services:1`.
- **Collector:** `~/aemo_production/aemo-data-updater` on .71, tmux `services:0`.
- **Integrity check:** `scripts/weekly_integrity.py` now runs daily at 04:17 over all 12 base tables (5-minute: prices5, scada5, transmission5, bdu5, curtailment_regional5, curtailment5, curtailment_duid5; 30-minute: prices30, scada30, transmission30, demand30, rooftop30; plus `demand30.demand_less_snsg`). It takes the DuckDB lock between collector cycles and does not stop the collector. Sunday emails the full report; other days email only if something was missing. 175 unreachable historic intervals are in `~/aemo_production/logs/integrity_known_gaps.json`. Survey time is NEM time (UTC+10): the host clock is on daylight saving. Detail in SYSTEM.md "Data integrity".
- **Top-row tabs:** Today, Generation mix, Prices, Demand, Batteries, Futures, Generators, Curtailment, PASA, Network, Gas. Prices subtabs: Price Analysis, Price Bands, Period Compare, Year on year.
- **Generation mix subtabs:** Yr on yr, Stack, Compare regions, Time of day, Trends, Transmission.
- **Futures data:** `~/aemo_production/data/futures.csv`, weekly Sunday 00:00 rows, runs to 13 Dec 2026 (329 rows). Update by saving the NEM-Review export in `~/futures_updates/` as `nemreview_raw_<date>.csv.raw`, keeping only its weekly 00:00 rows (drop the trailing part-week row stamped with the export date), and running `~/aemo_production/data/update_futures.py <file>` (merge: union of dates and columns, new wins). **Aug–Oct 2026 exports gave the newest 16 contracts (2029 Q3–2030 Q2) only as daily 17:00 rows** (the 25 Nov and 7 Dec exports had them in the weekly rows, so check before averaging): average them Mon–Fri into the following Sunday (NEM-Review's own weekly rule, checked exact) — `~/futures_updates/build_futures_update.py` does this. Six mid-week part-week rows from Mar–Jul 2026 remain. The Monday launchd job `com.aemo.update-futures` has not run since 4 May 2026.
- **duid_mapping:** audited 8 Oct against AEMO sources; weekly refresh (cron Sun 05:10) fills gaps and emails conflicts — first live run 11 Oct. Pump loads carry fuel NULL and are out of all generation totals. **Open:** 14 refresh conflicts to review; stale `tests/api` fixture DB.
- **PASA tab:** "now" comes from PD-PASA (`outages_pdpasa.parquet`, every 30 min) spliced with ST-PASA after PD's horizon; Now has a supply-impact strip (coal % out, MW out vs demand, price by region). Rebuilt 10 Oct with four subtabs (Now & 7 days, Extended outages, Return-date changes, Transmission); logic in `web/pasa_data.py` and `web/pasa_transmission.py`; the Today outage tile uses the same code and `duid_mapping`. Feeds come from the outage monitor (tmux window 7, `~/aemo_production/outage_monitor`, local git only); see SYSTEM.md "PASA data".
- **PASA › Coal outages (LIVE 24 Dec, late):** `/pasa/coal` (`web/coal_outages.py`): coal MW offline by day (by week above 400 days), planned / unplanned / not in plan, and a sortable table by station or unit, from 1 July 2021. Cause is AEMO's MT-PASA state from 14 Oct 2023 and an estimate before that (84% of MW-days match AEMO's label on Nov 2023 to Sep 2025). Method in SYSTEM.md. Liddell is left out on David's decision. **Open:** 8 and 16 Nov 2026 have no bids: AEMO never posted Bidmove_Complete for them; the offers are in `Next_Day_Offer_Energy_SPARSE`, which needs its own parser.
- **Batteries subtabs:** Fleet (`/batteries`, alias `/batteries/fleet`) and Time of day (`/batteries/tod`, module `web/battery_tod.py`). **Demand tab** (`/demand`, after Prices; module `web/demand_tod.py`): demand by time of day, this period vs 52 weeks earlier, with operational/total and storage-load toggles. Both modules are framework-free and carry their own CSS scoped under `.btod` / `.dtod`; the standalone test apps `battery_tod_app.py` (5097) and `demand_tod_app.py` (5096) still work but are not running. `_build_url(base, /, **params)` is positional-only in `base` because `/demand` has a `base` query param.
- **Open (Demand tab):** sunny-days-only filter; modelled household-battery line (flagged as estimate); median price option; legend cramped at phone width. Reasoning and figures in the 5 Nov (midday) entry.
- **Open (analysis):** battery earnings vs WACC rerun on full-year operating batteries only; SA utility solar −19% (Aug–Nov 2026 vs 2025) unexplained. Figures in the 5 Nov (late afternoon) entry.
- **Open:** the futures launchd job is dead; not investigated (it only merges a file dropped by hand, so manual runs lose nothing).
- **Open:** collector scada30 catch-up bug (23 Oct): `collect_30min_scada` only builds endpoints newer than `MAX(scada30)`, so a scada5 file that lands after a later endpoint has been built leaves that label empty, and `gap_repair` does not rebuild it because no 5-minute row was newly inserted. Hit once after the 23 Oct NEMweb stall; fixed by hand.
- **Catch-up repair (13 Nov):** `scripts/catchup_repair.py` in aemo-data-updater, cron every 15 min, runs the integrity repair and emails once the collector has caught up after downtime but left holes. See SYSTEM.md "Data integrity". The collector still fetches newest-first; this repairs after it rather than changing it.
- **Catch-up repair, first live use (17 Nov):** after a ~16 h outage it recovered 1,073 of 1,104 holes and then, by design, did not retry the other 31 inside 24 h; a manual `weekly_integrity.py --no-email` filled them. Open: whether a second attempt after an hour would be better than waiting for 04:17.
- **Network tab is LIVE (25 Nov 2026, 09:30 AEDT restart of `services:1`):** subtabs Hotspots, Map, Causes, Units, Now, plus `/network/area` and `/network/unit` (`web/network.py`). Data: the collector stores binding constraints and AEMO local price adjustments each cycle in `~/aemo_production/data/constraints.duckdb` (readers use `constraints_readonly.duckdb`; history from 1 Jul 2024); `network_summary.duckdb` is rebuilt every 15 min by cron (`aemo-data-updater/scripts/build_network_summary.py`); the map reads `web/network_geo.json`, exported on the Studio by `snakeplay/AEMO_spot/analysis_code/network_map/export_network_geo.py` and copied here by hand. Crons: `constraints_repair.py` 04:45, network outages applied by the collector each cycle (since 3 Dec; the :07/:37 `refresh_network_outages.py` cron is retired), `backfill_constraints.py --auto` 05:30 on the 3rd/10th/17th/24th. Area names: `aemo-data-updater/config/network_area_names.csv`. Plan and results: `snakeplay/AEMO_spot/plans/congestion_data_plan.md`. **Trap: this checkout IS the live code. The 00:15 nightly restart serves whatever is committed or even just saved here, so the four table subtabs went live at 00:15 on 25 Nov before David had reviewed them. Unreviewed work must not sit in this checkout overnight; use a branch in a separate worktree for the test port.** **Also live since 25 Nov ~10:20:** an Equation view on the area page (`/network/area?id=…&view=equation`: plain-English note, left and right sides of the constraint, term by term), "Rank by" hours or energy on Hotspots and Map with a 12-month rank and movement, five causes (network as built, equipment outage, stability limit on a plant, commissioning, other cap on a plant), Units ranked by share of intervals, GWh or $m. Data: `generic_constraint_rhs` and `emsmaster` in `constraints.duckdb` (filled by `backfill_constraints.py --fill-rhs`, also run by `--auto`); builder outputs `constraint_equation*`, `constraint_hour`, `area_rank`, `area_note`; stable area ids in `~/aemo_production/data/network_area_registry.json`; hand notes in `aemo-data-updater/config/network_area_notes.json`; monthly change report cron `15 7 11 * *` (`scripts/network_change_report.py`). **Handoff for the whole congestion project (objectives, decisions, rules, open list): `snakeplay/AEMO_spot/plans/network_congestion_SESSIONS.md` on the Studio — read it first.** Open here: route tests in `tests/web/test_network_routes.py` read the live DB and break when its shape changes; two `constraints.duckdb.bak_*` backups to delete once settled. Disk on .71 read 63 GiB free at 10:22 on 25 Nov and 511 GiB by 10:51 after a cleanup of `ITK_SYSTEM_WORKER` done outside this work (`~/cleanup_20261125`).
- **DuckDB locking (25 Nov review):** readers never lock (replicas); failures are side writers vs collector on the primaries. Recommendation: writer-side fix now, Quack trial on a copy, adopt Quack after DuckDB 2.0.1/2.0.2; not DuckLake. See 25 Nov (late morning) entry.
- **Replicas by clone (25 Nov):** `*_readonly.duckdb` are APFS clones of the primaries (aemo-data-updater 3e0d9e6); look for `(clone)` in the collector log. .71 at 511 GB free after cleanup. Bid file sets persist in `data/bid_file_state.json` since 25 Nov 19:03 (a38cfd5), so a restart no longer re-processes the daily bid files; if the file is lost run `scripts/seed_bid_file_state.py --write` before restarting.
- **Chart export (LIVE 4 Dec ~10:50):** every web-app chart has a "Download" toolbar button (camera icon, right end; labelled "Download for article" until 24 Dec) giving a transparent 3x PNG with the ITK byline (`web/chart_export.py`); map charts excluded. Never put the literal `Plotly.newPlot` in that script (route tests count it). Download width is capped at 2,400 px since 6 Dec.
- **Prices Year on year subtab (LIVE 5 Dec ~11:45 AEST):** `/prices/yoy` (`web/price_yoy.py`): price by time of day, what changed (need and met), offers by price band from `bids_readonly.duckdb`; region, range (incl. qtd and custom), time-of-day block and fuel pills. **The Evening peak web tab is retired**; `/evening-peak` redirects to `/prices/yoy?block=evening`. The iPhone API evening-peak router is unchanged.
- **Open:** whether to relabel Batteries-tab Util % as cycles a day (it is discharge ÷ storage per day × 100).
- **Battery capacity is measured usable capacity (LIVE 12 Dec 2026):** `duid_mapping.capacity_mw` / `storage_mwh` for batteries hold usable MW and MWh; registered values in `*_registered` columns. Nightly `build_battery_capacity.py` 06:20 (gate of five checks; mapping updated only when green). Tables `battery_capacity`, `battery_capacity_monthly` (aemo DB) and `battery_unit5` (bids DB, from 1 Nov 2025). Batteries tab excludes commissioning months and uses monthly usable MWh. Method in SYSTEM.md under `duid_mapping` maintenance; reasoning in the 12 Dec entry. **Open:** flagged units to review (LIMBESS1 537 vs 400 registered, CGBESS01, NESBESS1/2, TB2B1 45 vs 84, three es_unreliable fallbacks ERB02/SMTHBES1/TRGBESS1); nightly job green on all 12 runs 13–24 Dec.
- **Trends charts (21 Dec):** EWM lines start after a full 30-day span (NEM from 2 Mar 2020); `penetration_tab.py` is patched identically in both checkouts. The thermal vs renewables card is titled "generation" with a "TWh annualised" axis. **Open:** `duid_mapping` lacks eight legacy battery generating DUIDs and mislabels two Bouldercombe DUIDs (21 Dec entry).
- **Packages (updated 24 Dec):** every dashboard is on native Python 3.13.18 and DuckDB 2.0.1; the collector (`aemo-data-updater`, DuckDB 1.4.4) is the one left, due from 31 Dec. The five shared-environment services run from `aemo-energy-dashboard2/.venv313` (pins in `requirements-venv313.txt`; the old `.venv` and `uv.lock` are the rollback). pandas stays below 3 there: `outage_table` in `pasa_data.py` breaks. **Files newly created by DuckDB 2.0.1 cannot be opened by the collector's 1.4.4 or the monitor's 1.3.2**; existing files are fine. Plan and progress: `snakeplay/AEMO_spot/plans/dashboard_package_review.md` on the Studio.
- **Generators tab (LIVE 24 Dec 18:40 AEDT):** filters, groups and totals in the browser (`web/generators_pivot.js`); only range changes call the server. **Half-hour prices** for Oct 2021 to Jul 2024 are averaged through `web/half_hour_prices.py` on every web page. Not built: stored daily totals (5Y now loads in about 1 s). The other tmux services still run at background priority.
- **Station page (LIVE 24 Dec 21:43 AEDT):** `/station-analysis?station=…` or `?duid=…` (`web/station_page.py`) adds result by unit before and after losses, six years of loss factors, outages (coal, gas, hydro), network limits and offers. The last three are separate requests, `/station-analysis/{outages,network,offers}`. Fleet views (fuel/region/owner) are unchanged. Loss factors come from `data/loss_factors.parquet`, written by the Sunday `refresh_duid_mapping.py`. **The rest of the dashboard still shows revenue at the regional price, before losses.**
- **Price Analysis over long ranges (LIVE 24 Dec, late):** smoothing fits about 1,000 points and joins them (`_smooth_region`, only above 5,000 points); smoothed lines are sent as 2,500 points; raw lines above 20,000 points per region (All, long custom ranges) are sent as each day's low and high, and the chart title says so. Remaining time on All is the price-by-fuel table query, about 2 s.
- **Table download (LIVE 24 Dec):** every table has a Download button giving a transparent PNG (`web/table_export.js`). David does not want CSV or copy buttons. Class `itk-no-download` opts a table out.
- **Tests:** `tests/web` needs the settings in `~/aemo_production/aemo-energy-dashboard2/.env` loaded (`set -a; . …/.env; set +a`) or the four Trends tests error in a worktree.
- **launchd start confirmed by a real reboot (24 Dec 21:36):** a power cut restarted .68, .69 and .71 together; the dashboard came up under launchd 12 seconds after .71 booted.

## 2026-12-24 (last) — PASA › Coal outages, July 2021 on

**Asked.** David: rank coal stations by MW offline, planned or forced, for a chosen period and regions, with a chart over time; coal only; leave Liddell out; go back to July 2021, and look in the nemweb archives for planned v forced before AEMO's labels.

**Found.** MT-PASA DUID files are all still in NEMweb Current, back to 20 Aug 2020. `PASAUNITSTATE` starts in October 2023. Nothing earlier states a cause. The rebid reasons in MMSDM BIDDAYOFFER are free text and about 1% mention an outage or trip, so they were not used.

**Produced.** `outage_monitor/scripts/backfill_coal_plans.py` (one-off, 1,601 days) and `data/coal_mtpasa_history_2020_2025.parquet`; `web/coal_outages.py`; `tests/web/test_coal_outages.py`. 430 tests pass in `tests/web`.

**Decided and why.** The pre-October 2023 cause comes from notice: in the plan 28 days before the day and 14 days before the unit went down. Tuned on 2026 only (92%), tested on Nov 2023 to Sep 2025 (84%); planned comes out about 7% low and unplanned about 10% high in total, so errors partly cancel.

**Corrected, do not undo.** (1) Using 28 days' notice alone turns any long failure into a planned outage after four weeks (Callide C4). (2) Letting "planned" run to the end of an outage once any day was planned did the same to Callide C3 in 2023; it now runs on only if the notice held in the first 8 days. (3) Outages already running on 1 July 2021 take their start from the plans. (4) AEMO's file of 11 April 2023 has a publish date of 12 April 2026 inside; the script uses the file name.

**Note.** AEMO's own labels call Callide C3 planned from October 2023 although it had been out since a failure a year earlier. The page follows AEMO from that date.

## 2026-12-24 (late night) — Price Analysis: five regions, All, smoothed from 71 s to about 3 s

**Asked.** David: do the Price Analysis fix.

**Cause.** LOESS with a window of a tenth of the series, fitted at all 122,396 points per region, so the work grows with the square of the range. The page also sent every point (20 MB).

**Produced.** See the state block. Page size 0.5 MB smoothed, 0.9 MB raw. `tests/web/test_price_analysis_speed.py` (10 tests).

**Checked.** Against the exact fit on real prices: largest difference $0.51/MWh over one year (SA) and $0.05 over all time (NSW, SA). Raw high and low of each region unchanged. Series of 5,000 points or fewer are fitted exactly as before, so the Today and Stack charts are unaffected.

**Limit.** Zooming into raw All shows each day's low and high only; use a range of a year or less for every half-hour.

## 2026-12-24 (night) — One page per station; Download under every table

**Asked.** David, after the whole-dashboard review: leave Futures as it is; no CSV or copy buttons; a transparent image of any table; label the button "Download"; build the station page, with loss factors on it.

**Produced.** See the state block. aemo-data-updater cb8a5a1 (loss factors), dashboard 816bab3 and aa275bc. Tests: `test_station_page.py`, `test_table_export.py`; 403 pass in `tests/web`.

**Decided and why.** (1) Batteries are paid on AEMO's SECONDARY_TLF when discharging and charged on TRANSMISSIONLOSSFACTOR: AEMO's price limits for each direction equal the market cap times exactly those factors. (2) Offers are made at the unit, so they are divided by the transmission factor before banding: at 20 Dec most units' top band divided by their factor is $23,200. The Year on year offers chart and the bids app show offers as submitted. (3) A generator's list leaves out 'charge' constraints, which more output would ease. (4) Curtailment columns appear for wind and solar only. (5) AEMO's 2999 end date overflows pandas and would blank the current year; the loader sets it to 2100.

**Corrected, do not undo.** The Generators and Batteries tables use `renderVertical: "basic"` with `autoResize: false`. With a max height, Tabulator's default renderer redrew without end once about 25 rows were open. This was live from the afternoon's Generators change (NSW solar: stack overflow) and froze the tab once a button sat under the table. HPRG1 (no data in the range) no longer errors.

**Open.** Whether Batteries rows should open like Generators rows. Every active unit has a loss factor in AEMO's November file; a unit newer than the latest file shows a note instead. Phone width: the range buttons run off the side of the station page.

## 2026-12-24 (package update) — Every dashboard except the collector moved to Python 3.13 and DuckDB 2.0.1

**Asked:** carry out the package review in its suggested order.

**Method:** each app ran old and new side by side on spare ports against live data, and every reachable page was compared by value; Panel pages were compared in a browser.

**Done**
- Monitor (`~/tmux_files/monitor_services.py`): reads `aemo_readonly.duckdb`, so the hourly lock texts should stop; IEA check matches the real process; bids, demand forecast and iOS API added (the API is healthy when it answers 401). Tests in `test_monitor_services.py`. The false IEA alert open since 4 Jul was cleared.
- Shared environment `.venv313`: NEM dashboard, gauge, spot prices, IEA, iOS API. Launch lines changed in `start_services.sh`, `restart_dashboards.sh`, `start_dashboard.sh`, the plist and `iea_dashboard/run.sh` (backups `*.bak_20261224_venv313`). Spot prices no longer starts through `uv run`, which would have reset the packages to `uv.lock`.
- `nem_bids_app`, `intl_energy`, `aemo-demand-forecast` rebuilt at the same `.venv` path; old ones kept as `.venv_x86_20261224` / `.venv_20261224_old`. The first two were Intel builds. Isso: mistune 3.4.0, werkzeug 3.1.9. On .68: Django 6.0.11, `ai_indicators` and `itk-dash-fastapi` rebuilt.
- Gallery (karenleitch.com): own native environment, 13 paintings added, filters re-set by eye, Recently Added button.

**Faults found on the way**
- Year on year prices returned a 500 when two visitors hit one worker at once (`ATTACH` clash in `price_yoy.py`). It happened on the old packages too. Fixed with a lock and `IF NOT EXISTS`.
- Network tables joined names in no stated order (`string_agg(DISTINCT ...)`). Fixed; keep an `ORDER BY` in any new one.
- Spot prices: Matplotlib 3.11 refuses the Mac window backend on worker threads, and Panel 1.12 changed default table styles. `display_spot.py` now sets both itself.
- Three `collect_daily.py` runs in `intl_energy` had hung since 19 Nov, 25 Nov and 1 Dec on akshare calls with no timeout. Ended; the calls now give up after 120 s (daily) and 60 s (weekly).

**Not done / open**
- Collector environment: from 31 Dec, after a week of the above running.
- The 00:15 restart and a reboot have not yet run with the new launch lines.
- iOS API: `API_TOKENS_FILE` is not set, so it accepts any token. Cloudflare Access refuses outside callers (403), so this matters only on the machine itself.
- 10 of 274 iOS API tests fail on old and new packages alike: the test fixture lacks `scada5`.
- `~/Library/LaunchAgents/com.itkservices.aemo-api.plist` (not loaded) still names the old `.venv`.

## 2026-12-24 — Python and package review of all dashboards

**Asked.** David: lock texts still arrive regularly; as part of the DuckDB replica review, check Python and package versions on every dashboard and recommend updates.

**Found.** (1) The texts are false alarms: `monitor_services.py` opens `aemo_test.duckdb` at :30 while the collector is writing. 54 in October, 50 in November, 56 in December to date; none since 1 November had another cause. (2) Its IEA check has matched a retired process name since 4 July, and bids, demand forecast and the iOS API are not monitored. (3) Two collector lock failures since 3 December, both `backfill_constraints.py --auto` at 05:30 (10 and 17 Dec). (4) `aemo-energy-dashboard2/.venv` serves five public services on July 2025 packages. (5) The bids and commodities venvs are Intel builds under Rosetta, 40-44 ms against 24 ms on one query. (6) Three `collect_daily.py` runs have been stuck since 19 Nov, 25 Nov and 1 Dec.

**Tested on temporary copies, since deleted.** DuckDB 2.0.1 writes our existing files and 1.3.2/1.4.4/1.5.5 still read them; files newly created by 2.0.1 are unreadable to all three. 2.0.1 still refuses a second process; Quack handled two concurrent writers and a reader.

**Decided.** Nothing yet; nothing live was changed. Recommendation is to keep the cloned replicas, fix the monitor, then upgrade in the order in the plan.

**Open.** David to approve the plan.

## 2026-12-24 (review) — Whole-dashboard review: what to add, and wider access

**Asked.** David: what would make the dashboard more useful, including if it were made more widely available. Suggestions only; nothing built.

**Measured on live.** `nemgen.itkservices2.com` answers with no login. 20 clients requesting pages with no pauses: 18 pages/s, median 1.0 s, 95th percentile 3.2 s, no errors. Prices › Price Analysis with five regions, All and smoothing on takes 71 s and returns 20 MB (LOESS on every half-hour; one region unsmoothed takes 0.4 s). A stray quote in `region` or `duid` returned 200 on 20 pages; that is not a security review. `/docs` is public.

**Futures.** ASX Energy website terms (12 June 2026) bar republishing without written consent, and Datacentre terms clause 3.3 bars display. The public Futures tab uses settlement prices exported from NEMreview. Raised with David.

**Suggested order.** (1) Futures behind a login or consent obtained; cap the All range; page caching. (2) CSV and copy on every table, data download on every chart, rename the chart button. (3) One page per station joining outages, constraints, bids and curtailment. (4) Daily "what changed" page. (5) Emissions; loss factors in station revenue (revenue is generation x regional price today). (6) If promoted: serve from a machine other than .71, which is also the collector and the Tailscale subnet router.

## 2026-12-24 (late) — Generators: Coal + NSW opens to the stations

**Asked.** David: picking Coal and NSW should list the NSW coal stations, then the DUIDs; he only got the total for the fuel.

**Cause.** The new pills narrowed the table to one closed Coal row, and clicking its name opened the fleet charts. Only the small arrow opened it.

**Done (live).** Picked groups and only-row groups start open down to stations; clicking a fuel, region, owner or station name opens the next level; its charts moved to a "charts" link. DUID names still go to charts. Rows the user closes stay closed. Batteries keeps the old behaviour (name goes to charts). Do not make names on Generators navigate again.

## 2026-12-24 (night) — Generators live, prices corrected everywhere, dashboard at normal priority

**Asked.** David: put Generators live, make the price corrections elsewhere, start the dashboard at normal priority.

**Prices.** All web pages now read `half_hour_prices.py`; a test fails if one reads `prices30` directly. Recent figures compared with the old service on 13 pages: unchanged to rounding, except Futures weekly spot (up to 0.13%, 2021–2024 weeks). Yr on yr left alone: it only looks back two years. The iPhone API and the stored `prices30` rows were not changed.

**Priority.** launchd job in the user domain, chosen over a LaunchDaemon (needs the admin password) and over cron calling `ssh localhost` (needs a new key). Generators 1Y 1.2 s to 0.35 s, 5Y 3.5 s to about 1 s. Tested: crash (back in 1 s), nightly-style restart, launchd refusing (falls back to tmux). Old scripts kept as `*.bak_pre_launchd_20261224`.

## 2026-12-24 (evening) — Generators tab: filtering in the browser, 2021–2024 prices corrected

**Asked.** David: do step 1 of the plan and correct the 2021–2024 prices.

**Built (branch `generators-client-filter`, not live).** Flat unit rows go to the browser and `generators_pivot.js` filters, groups and totals them; pills include rather than exclude. SA wind is 2 clicks, no requests, about 33 ms a click. YTD totals match live on all 926 rows. `PRICES_HALF_HOUR` averages the 5-minute rows of Oct 2021 to Jul 2024 for Generators, Station Analysis and Batteries.

**Also fixed.** The table was rebuilt every 30 s by the header clock's htmx event, collapsing open rows (confirmed on live). Group 2 "(none)" had no effect because the empty value was dropped from the link. Back/Forward without an htmx snapshot now gets the full page.

**Effect of the prices.** 5Y total revenue $109.6bn to $109.0bn (−0.6%); 2023 −1.6%; H1 2024 −2.9% (solar −8.3%, batteries −8.4%). 1Y and YTD unchanged.

**Open.** David to review on 5099. The stored `prices30` rows were not changed, so the Prices tab (VWAP by fuel, bands), Generation mix tables and the battery and demand time-of-day pages still use one 5-minute price per half-hour in that window.

## 2026-12-24 — Generators tab: refining is slow, diagnosis and plan

**Asked.** David: first load is acceptable, refining the selections is unusable; confirm and plan a fix. He suggested starting with nothing selected, or storing intermediate results.

**Found.** (1) Each pill is a server round trip whose link is written from the last rendered page, so clicks made before the reply are lost: 11 clicks at 400 ms took about 15 s and kept one. (2) Everything starts selected, so SA wind takes 11 clicks. (3) `services` runs at background priority: 1Y takes 1.2 s live and 0.37 s from ssh. `taskpolicy` does not lift it.

**Proposed, not built.** Filter in the browser (33 ms per change), pills that include rather than exclude, launch at normal priority, then a stored daily totals table (5Y query 681 ms to 8 ms). Nothing live was changed.

**Open.** David to approve the plan. Separately, 5Y and custom revenue uses one 5-minute price per half-hour for Oct 2021 to mid-2024 (`prices30` raw rows): total overstated 1.6% in 2023 and 1.5% in 2024.

## 2026-12-21 — Trends charts start at the first full 30-day average

**Asked.** On Generation mix › Trends, the thermal vs renewables chart opened with coal+gas at zero and both lines ramping up. David asked that the plot start once a full 30 days of average exists.

**Found.** Two causes. Rooftop data starts 1 Jan 2020 and SCADA on 1 Feb 2020, so for January 2020 "renewable" was rooftop only and "coal+gas" was zero. Then the EWM (`adjust=False`) starts from the first value and takes about a span to settle.

**Done.** `penetration_tab.py`: new `_ewm_after_warmup()` blanks the first span of days; the thermal vs renewables chart first trims to the first day on which both series are above zero. The by-fuel chart drops its warm-up span per fuel. NEM lines now start 2 Mar 2020 (rooftop on the by-fuel chart 31 Jan 2020; TAS thermal vs renewables 7 Mar 2020 because Tasmanian gas first ran on 6 Feb). The same patch is in both checkouts: `main` c894ba6 (the copy the web app imports) and `web-dashboard-redesign` d55bf73 (the copy `tests/web` exercises), with `tests/web/test_trends_warmup.py`. Tested on 5099 with `PYTHONPATH` pointing at a worktree of `main`; `services:1` restarted ~13:00 AEDT.

**Note for next time.** Running `tests/web` from a fresh worktree needs `AEMO_DUCKDB_PATH=/Users/davidleitch/aemo_production/data/aemo_readonly.duckdb`; without it the data service looks for parquet files in the worktree. To test a change to a shared module on 5099, run uvicorn from `aemo-redesign/src/aemo_dashboard/web` with `PYTHONPATH=<worktree of main>/src` and a symlink to `aemo-energy-dashboard2/.env` in that worktree.

**Later the same day.** David agreed the card should not say "share": it is now titled "thermal vs renewables generation" and the y axis reads "TWh annualised" (axis label in both checkouts, title in `app.py`).

**Open.** `duid_mapping` lacks eight legacy battery generating DUIDs (BALBG1, BHBG1, DALNTH01, DPNTBG1, GANNBG1, RIVNBG2, TIBG1, WANDBG1, to mid-2024) and mislabels two Bouldercombe DUIDs (BBATTERY is the generating unit, tagged load; BBATRYL1 is its load, tagged Ballarat VIC); found while building a battery chart on the Studio (`snakeplay/research_pngs/battery_evening_share_20261221/`), not fixed.

## 2026-12-15 — Futures data updated to 13 Dec 2026

**Asked.** Update the futures file from the NEM-Review export of 15 Dec 2026 17:25.

**Done.** The export had weekly rows for 22 Nov to 13 Dec plus a part-week row stamped 15 Dec, 61 live contracts in each, the 2029 Q3–2030 Q2 contracts included in the weekly rows. Dropped the 15 Dec row, saved as `~/futures_updates/nemreview_raw_2026_12_15.csv.raw`, backed up `futures.csv.bak_20261215`, ran `update_futures.py`: 328 → 329 rows (13 Dec added), 124 columns; zero cells in the existing 328 rows changed. `/futures` on 5008 returns 200 with no restart.

**Found, not changed.** In `futures.csv` every contract for delivery 2022 Q4–2024 Q4 stops on 1 Jan 2023; David's 2025 exports (Studio `~/Downloads`, e.g. the 7 Jul 2025 file) carry them to expiry. A filled research copy is on the Studio at `snakeplay/research/price_forecast_12m/data/futures_merged_research.csv`. Filling the live file awaits David's decision.

## 2026-12-24 — Battery capacity follow-up: cleanup, replica test fixed

**Checked.** `build_battery_capacity.py` ran 12 times (13–24 Dec), gate green every time, no red; today 61 measured, 3 registered_fallback, 10 commissioning.

**Done.** Removed the three worktrees (all branches merged and pushed), `~/worktrees/bcap_test` (2.5 GB) and `data/battery_backfill_staging.duckdb`. Rewrote `tests/test_readonly_replica.py` (aemo-data-updater) to use tmp_path for every collector path, with a guard test that the production replica is untouched; full suite now runs without `--ignore` (590 passed; failures are the pre-existing ones). SYSTEM.md trap note updated.

**Open.** Flagged units (state block); the 6 Dec article still carries 0.61 / $17k (measured basis 0.73 / ~$21k).

## 2026-12-12 — Battery capacity set to measured usable MW and MWh (collector, nightly job, dashboard)

**Asked.** A reader questioned the 0.61 cycles a day in the 6 Dec battery note. David asked that battery MW and MWh be set at their usable maximum everywhere (dashboard and any later use), verified with traffic-light tests.

**Found.** AEMO's Next_Day_Dispatch UNIT_SOLUTION carries, per battery DUID every 5 min, INITIAL_ENERGY_STORAGE / ENERGY_STORAGE (MWh) and AVAILABILITY (MW offered). Across 44 batteries the stored-energy drop equals metered discharge (median ratio 1.04; Eraring 0.99), so stored energy is energy at the meter; charging carries the losses (median 0.83). Stored-energy range is close to registered MWh for most units (fleet median 1.01). Offered MW is the bigger gap: HPR1 75 of 150, HBESS1 150 of 200, VBB1 ~240 in spring and 45 from November (seasonal reservation), SWANBBF1 202 of 250. Eraring stage 1 (ERB01): 460 MW, 1,896 MWh usable; AEMO registers 1,997, Origin quotes 1,770; its longest single discharge is 1,700 MWh.

**Done.**
- Collector (aemo-data-updater 08125f5): one parse of UNIT_SOLUTION now writes `bid_dispatch` and new `battery_unit5` (bids DB). Collector restarted 11:31. Backfilled 1 Nov 2025 to 11 Dec 2026 (406 trading days, 6.9 M rows, 74 DUIDs) into a staging DB, merged in one transaction, bids replica refreshed.
- Nightly `scripts/build_battery_capacity.py` (0907444, 327190c, 8a7eb11): rules in SYSTEM.md. Decided: no clamp at registered MWh (Limondale ran 510 MWh continuously against 400 registered); demonstrated single discharge is a floor on usable MWh; commissioning months carry no usable value. First production run 12 Dec ~11:48, gate green, 72 battery rows updated (58 measured, 3 registered_fallback, 11 commissioning); snapshot `duid_mapping_history/battery_capacity_snapshot_20261212.csv`. Cron 06:20, `--email-policy red-or-sunday`.
- Weekly refresh (e4e8716): compares and fills batteries through the registered columns.
- Acceptance tests `tests/test_battery_capacity_live.py` (7c568e8), 13 green: independent SQL recomputation of ERB01's Nov range and of single-discharge runs, no missing trading day or unit dropout, Eraring between Origin and registered, HPR1 65–90 MW, VBB1 Sep ≥ 200 / Dec ≤ 100 MW, WOORB1 and TB3B1 commissioning, fleet usable within 10% of registered. Two first-run failures were the tests (fleet was 47 units in Nov 2025; a commissioning-month run), not the data.
- Dashboard (battery-usable 8db7f41, 0a0c5e0; merged to web-dashboard-redesign; services:1 restarted 12 Dec): fleet table and station trend use monthly usable MWh and leave out commissioning months; labels Usable MW / Usable MWh; units never measured (KEPBG1, MVSES1) keep mapping values. Tests 347 green. Live 30-day subtitle: 63 DUIDs, 23,032 MWh usable storage, 10 commissioning units not counted.
- Studio chart `snakeplay/research_pngs/battery_margin_per_mwh_20261205/` rerun on the new basis: fleet 0.73 cycles a day and $20.7k per MWh-year over 5 Nov–4 Dec (published note said 0.61 and $17k).

**Incident.** Running the collector suite in a worktree without `.env` made `tests/test_readonly_replica.py` clone the empty `aemo.duckdb` over `aemo_readonly.duckdb` (~11:17–11:25). The next collector cycle restored it. All later runs used `--ignore=tests/test_readonly_replica.py`; trap recorded in SYSTEM.md. Fixing the test to use temp paths is open.

**Open.** Review flagged units (state block). Delete the staging DB and worktrees once settled. Make `test_readonly_replica.py` use temporary paths. The 6 Dec article still carries 0.61 / $17k.

## 2026-12-07 — Futures data updated to 6 Dec 2026

**Asked.** Update the futures file from the NEM-Review export of 7 Dec 2026 09:07.

**Done.** The export had five weekly rows (8 Nov to 6 Dec), 60 live contracts in each, the 2029 Q3–2030 Q2 contracts included in the weekly rows, and no part-week row (export on a Monday, so 6 Dec is a full week). Saved as `~/futures_updates/nemreview_raw_2026_12_07.csv.raw`, backed up `futures.csv.bak_20261207`, ran `update_futures.py`: 326 → 328 rows (29 Nov, 6 Dec added), 124 columns; zero cells in the existing 326 rows changed. `/futures` on 5008 shows 6 Dec 2026 with no restart.

## 2026-12-06 — Batteries time-of-day chart: title, price-line artefacts; download capped at 2,400 px

**Asked.** David is using the NSW Batteries time-of-day chart in an article; show the region on the plot and remove the artefact spike in the discharge price line, then restart.

**Done.** `web/battery_tod.py`: the figure now has a Plotly title with region and dates (the article download has no page heading). Plotted prices count anything above $300 as $300 (`PRICE_CAP`; spot line too), and a side's price is left off a half hour where that side ran at a material level on fewer than half the days (`MIN_ACTIVE_DAYS`, new SQL columns `dis_active`/`chg_active`); logic moved to pure `add_prices()`. Tiles still use every MWh at its full price. `web/chart_export.py`: download scale is now min(3, 2400/width), because the first article downloads came out 5,277 px wide and WordPress downsizes anything over 2,560. Tests: 3 new in `test_tod_routes.py`, one changed in `test_chart_export.py`; 336 pass.

**Found.** The NSW 16:30 spike ($165) survived the $300 cap. Batteries discharge at 16:00–16:30 on about a third of days, the dear ones, so that slot's volume-weighted price is an average over a self-selected few days. The active-days rule removes it; the 10%-of-peak rule alone did not (the slot was at 13%).

**Checked.** Port 5099: NSW, NEM and SA downloads all 2,400 px wide, transparent, no page errors; NSW chart viewed. Merged, `services:1` restarted about 09:45 AEST.

## 2026-12-05 — Prices: Year on year subtab (live); Evening peak tab retired

**Asked.** A visualisation of why spot prices since October 2026 are above a year earlier, selectable by region with NEM the default, with the article download button. David agreed to drop the Evening peak tab's stacked areas and use prices plus a waterfall, with an offers panel added because a volume waterfall cannot show a bidding change.

**Done.** `web/price_yoy.py` (new, framework-free, CSS under `.pyoy`) and route `/prices/yoy`, the fourth Prices subtab. Pills: region, range (7d, 30d, 90d, qtd, ytd, 1y; prior window 52 weeks back), time of day (all, overnight, morning, solar, evening; hours as revised below), offers from (coal, gas, hydro, battery; default gas for SA, hydro for TAS). Content: summary table (average price, average with prices above $300 counted as $300, share at or below $0, share above $300); chart 1 price by half-hour of day, capped at $300; chart 2 change in mean MW in two halves, "What had to be met" (demand, battery charging, pumping, less wind, less utility solar, total) and "How it was met" (coal, gas, hydro, battery discharge, balancing item); chart 3 capacity offered by price band from `bids_readonly.duckdb` (first use of the bids database by this app; `BIDS_DUCKDB_PATH` overrides the path). Offers query cached 15 minutes. Coding delegated to a sonnet subagent from a written spec; `tests/web/test_price_yoy.py` (13 tests).

**Checked.** 321 web tests pass. Page viewed on port 5099 for NEM 30d and NSW qtd overnight; three charts, three download buttons, download works, no page errors. Numbers agree with the hand analysis of 4 Dec (`snakeplay/research_pngs/spot_prices_2026_vs_2025_20261204/`): NSW qtd $113 against $75; NSW coal overnight $0–50 band 1,107 MW a year earlier, 6 MW now; NEM qtd solar hours battery charging +1,557 MW, coal +1,475 MW.

**Decided.** The balancing bar ("Net imports and other", "Other" for NEM) is the total minus coal, gas, hydro and battery discharge, so the right half sums to the left total without reading interconnector flows. Demand is operational demand (excludes battery charging and pumping, net of rooftop).

**Changed after David's review (same day).** Wind and solar labels follow the sign ("Less wind" / "More wind"). Rooftop solar has its own bar and Demand is operational demand plus rooftop output; the total is unchanged. Blocks are now overnight 22–06, morning 06–09, solar 09–17, evening 17–22. Custom date range added (reuses `_render_range_pills`; prior window 52 weeks back; bad dates fall back to 30d). **The Evening peak web tab is retired** at David's request: removed from `TABS`, `_evening_peak_content` deleted (about 389 lines), `/evening-peak` redirects (307) to `/prices/yoy?block=evening` carrying a valid region. The iPhone API router `api/routers/evening_peak.py` and `tests/api/` are untouched. 332 web tests pass.

**Known.** `range=1y` takes about 8 s (5-minute price and generation queries, not the offers query). Titles are one line and may overflow at phone width. Offer prices are as bid, before loss factors.

**Live.** David reviewed on 5099 and asked to merge. Fast-forwarded `web-dashboard-redesign` to f62473c, restarted `services:1` about 11:45 AEST (old processes gone, launch line from `restart_dashboards.sh`); `/prices/yoy` 200 with three charts, `/evening-peak` 307 to the new page, Today, Prices, Demand, Batteries, Network, Futures and Generation mix 200. Test server, worktree and branch removed.

**Later the same day.** Price chart legend now carries each period's average (prices above $300 counted as $300, same figure as the summary table) at font size 15, with a fixed legend entry width because Plotly measures legend text before the web font loads and clipped the labels. Hover labels keep the plain names. Built in a worktree, checked on 5099, merged and `services:1` restarted about 13:30 AEST. 333 web tests.

**Open.** Why evening peak prices rose over the last 30 days despite the extra batteries (first look, NSW 1 Oct–3 Dec evenings: battery discharge +661 MW, coal −580 MW; of ~2,650 MW of battery capacity offered about 2,060 MW is priced above $100). `range=1y` load time (8 s).

## 2026-12-04 — Download-for-article button on every chart (live)

**Asked.** Dashboard screenshots in notes carry the cream page and screen resolution, which look wrong in the docx and RenewEconomy versions of a Quarto article. David wanted the most efficient fix and chose a dashboard-side export.

**Done.** `web/chart_export.py` (new) plus three lines in `app.py`: the shell loads its script right after plotly.js. The script wraps the newPlot function once, so every chart gets a toolbar button "Download for article (transparent PNG, 3x)" with no per-chart code. Clicking it draws the chart off-screen as shown (zoom, hidden series kept) with transparent paper, plot and legend backgrounds, adds the byline `Data: AEMO · Visualisation: ITK` (ASX on `/futures`) in a 26 px strip under the plot, and downloads `itk_<title or path>_<YYYYMMDD_HHMM>.png` at 3x (about 4,050 px wide). Map charts (scattermap etc.) get no button because map tiles do not export. `tests/web/test_chart_export.py` (5 tests).

**Checked.** All 92 web tests pass. Headless Chrome against port 5099: /prices/analysis, /generation-mix/stack, /batteries/tod each give a 3.00x RGBA PNG with alpha 0 in all four corners and no page errors; viewed composited on white; /network/map has no button.

**Trap, do not undo.** The script must never contain the literal string `Plotly.newPlot`: `test_network_routes.py` counts it to count charts on a page (the first draft broke two tests). It uses `P.newPlot`; a test guards this.

**Live.** David asked to merge without the 5099 trial. Fast-forwarded `web-dashboard-redesign` to 97b6768, restarted `services:1` about 10:50 (Ctrl-C, pgrep showed the old processes gone, launch line from `restart_dashboards.sh`). On 5008: /prices/analysis and /futures exports were 3.00x RGBA with transparent corners and no page errors; /, /batteries, /network, /generation-mix/stack, /futures answered. Test server `export_test`, the worktree and the `chart-export` branch are removed.

**Open.** The button is visible to public visitors. Panel-era dark charts (`#282a36`) are not in the web app and are not handled.

## 2026-12-03 — One writer of constraints.duckdb: collector applies network outage files

**Asked.** Lock warnings still appear about once a day though they resolve; David chose option 3 (remove the collision) over leaving it or quieter logs.

**Found.** Every lock event since 25 Nov (1–3 a day) was the collector's constraints step waiting 2–6 s for `refresh_network_outages.py` (cron :07/:37) on `constraints.duckdb`. No failure since 25 Nov 10:09 (a manual equation-view job), no alert (SMS fires only when retries run out), no events on `aemo_test.duckdb` or `bids.duckdb`, none from sttm, integrity or repair jobs.

**Done.** aemo-data-updater 4892667: functions moved to `src/aemo_updater/network_outages.py`; the collector fetches the newest `PUBLIC_NETWORK` file in its constraints step before opening the DB (30 s timeout), upserts it in the same connection as the DispatchIS rows, refreshes the replica once, then writes `network_outages_last.txt` (same state file as the cron job, so no gap). Network error, empty file or failed write is logged and retried next cycle; an empty file is not re-downloaded. `scripts/refresh_network_outages.py` is a thin wrapper for manual runs. `tests/conftest.py` makes outage fetches fail offline in every test unless a test supplies one (without it a collector test hit nemweb). Tests: 7 new, 90 pass in 5.6 s. Collector restarted 16:35:19 between cycles; cycle 1 applied `PUBLIC_NETWORK_20261203153007` (6 new detail rows). Cron line commented out (backup `~/aemo_production/logs/crontab.bak_20261203`).

**Checked.** Bid file state loaded 66 bid / 404 dispatch files at restart (was 58/396 on 25 Nov), so it has been saving daily; the 25 Nov open item is closed.

**Verified 4 Dec 09:33.** No lock events in any log since the 16:35 restart (17 h, including the 04:17 integrity run and 04:45 constraints repair). Collector applied 34 outage files; 3 nemweb fetch drops were retried next cycle. Cycle median 27.5 s. constraints_repair: 0 missing. Bid file state saved 06:06.

**Remaining writers of constraints.duckdb besides the collector:** `constraints_repair.py` 04:45 daily, `backfill_constraints.py --auto` 05:30 on the 3rd/10th/17th/24th, manual jobs. Rare; they retry.

## 2026-11-25 (afternoon) — futures refresh to 22 Nov

**Asked.** Bring the dashboard futures data up to date from the NEM-Review export of 25 Nov 12:39.

**Done.** Raw export saved as `~/futures_updates/nemreview_raw_2026_11_25.csv.raw` (weekly 00:00 rows only, 4 Oct–25 Nov, 88 columns). Dropped the 25 Nov part-week row; wrote `futures_update_2026_11_25.csv` (8 weeks, 4 Oct–22 Nov). Backup `futures.csv.bak_20261125`; merged with `update_futures.py`: 320 → 326 rows, to 22 Nov 2026. `/futures` on 5008 serves 22 Nov, no restart needed.

**Found.** Unlike the Aug–Oct exports, this one carries all 16 contracts for 2029 Q3–2030 Q2 in the weekly rows, so `build_futures_update.py` was not needed. The overlapping weeks (4 and 11 Oct) match the stored values to 1e-14. NSW 2027 Q1 102.40, NSW 2029 Q3 102.63, VIC 2027 Q1 74.52 for the week to 22 Nov.

**Open.** The Monday launchd job is still dead (unchanged).

## 2026-11-25 (evening) — bid file state survives collector restarts

**Asked.** Fix the restart re-processing found at midday; deploy about 7 pm once the 10:46 restart's catch-up had finished; monitor and test the restart.

**Done.** aemo-data-updater a38cfd5: `aemo_updater/bid_file_state.py`; the collector loads `~/aemo_production/data/bid_file_state.json` at start into `last_files['bids']` / `['bid_dispatch']` and saves it after each successful bids merge (a failed merge is not saved, so a restart retries it; a missing or corrupt file falls back to re-processing). `scripts/seed_bid_file_state.py` rebuilds the file from the trading days `bids_readonly.duckdb` holds (dry run unless `--write`; refuses to replace an existing file without `--force`). Tests `tests/test_bid_file_state.py` (10). The 10:46 catch-up ended at 18:42. Seeded 58 bid + 396 dispatch files (all CURRENT files were in the DB), restarted `services:0` at 19:03:04 between cycles.

**Checked.** Start log: "Bid file state: 58 bid, 396 dispatch files already merged". Cycles 61 s (first cycle after any restart re-reads 12 files per 5-min feed), then 24 s and 23 s; `bids: o`, no bid files re-processed; all copies `(clone)`; `/network`, `/batteries` 200; replica current.

**Open.** The first state save happens when the next daily bid file is merged (about 04:30–06:00 tomorrow); check `bid_file_state.json` mtime then. If the state file is ever lost, run the seed script before restarting.

## 2026-11-25 (midday) — .71 disk cleanup; readonly replicas by APFS clone

**Asked.** .71 was 93% full; review the disk, clear what is safe, then fix the cause carefully without side effects on the collector, dashboard or access.

**Done.** (1) Deleted 11,291 old forecasting-worker run folders in `~/ITK_SYSTEM_WORKER` (258 GB, all older than 14 days; kept every run named in `docs/LIVE_STATE.md` on .69, the ESS policy stores, provenance, LP_INPUTS, DATA_PREPROCESSED); manifest, keep list and log in `~/cleanup_20261125/`. (2) `tmutil thinlocalsnapshots` released about 190 GB held by hourly local snapshots. Free space 61 GB → 511 GB. (3) aemo-data-updater commit 3e0d9e6: `replica.refresh_replica` clones the primary (`clonefile`) into `<replica>.tmp` and renames it over the replica, falling back to `shutil.copy2`; all four refresh sites use it (aemo, bids, constraints in the collector; `constraints_store.refresh_readonly`). Tests `tests/test_replica.py` (8, all in tmp_path). Collector restarted 10:46:44 in `services:0`; every copy since logs `(clone)` at 0.0–0.1 s (was 0.7–25 s).

**Measured.** One cycle changes 7.2 MB of the 2.1 GB `aemo_test.duckdb` and 3.2 MB of `constraints.duckdb`, which is what each hourly snapshot now holds instead of full replica copies.

**Decided, do not undo.** Clone in place rather than moving the replicas to a separate APFS volume: a move would change about 25 hard-coded paths and hide the files from the Mac Studio over SMB. Paths, bytes and the atomic rename are unchanged for readers.

**Found.** Bids were NOT stalled (an earlier reading in this session said they were; wrong). Bids come from daily `PUBLIC_BIDMOVE_COMPLETE_` files, so `bids: o` on most cycles is normal and the replica ending at 04:00 is the end of the previous trading day. But `last_files['bids']` and `last_files['bid_dispatch']` live only in memory, so after every collector restart all ~58 daily files on CURRENT look new and are re-processed 5 per cycle (58, 53, 48, 43 ...): about 12 cycles of ~190 s instead of ~25 s, holding the write lock longer, with no new rows. This also happened after the 24 Nov 14:31 restart (bids copied every cycle that evening). `tests/test_readonly_replica.py` opens a write connection on the live `aemo_test.duckdb`; do not run it while the collector runs.

**Open.** Seed the bids/bid_dispatch file sets from the DB (or a state file) at start so a restart does not re-process ~58 daily files. Optional `sudo tmutil addexclusion -p` for the three `*_readonly.duckdb` files. Writer-side lock fix from the morning review. Personal data on .71 (Messages 52 GB, Photos shared library 59 GB, Mail 42 GB, Dropbox 20 GB) left alone.

## 2026-11-25 (late morning) — DuckDB locking review (Quack, DuckLake)

**Asked.** As the files grow there are occasional locks; would Quack or DuckLake be better than the readonly-copy pattern?

**Found.** No reader has hit a lock: every app reads a `*_readonly.duckdb` copy. The lock errors in the logs are all writer against writer on the primaries: `sttm_update` (11:00 daily, retries and gets in), `refresh_network_outages.py` (:07/:37; failed at 10:09 today because a manual `fill_rhs` job held `constraints.duckdb` for longer than its 30 s of retries), `db_integrity`, and an anaconda python on 3 Nov. Replica copy of `aemo_test.duckdb` (2.1 GB): median 0.7 s, p99 2.6 s, max 24.9 s over 74,434 copies. Disk on .71 is 93% full (64 GB free); the three primary/replica pairs hold about 14 GB of duplicates. Collector venv runs duckdb 1.4.4, dashboard2 venv 1.3.2. DuckDB 2.0.0 LTS with Quack shipped 21 Oct 2026; DuckLake 1.0 shipped Apr 2026 and needs a Postgres catalog (or Quack) for several writers.

**Decided (recommendation, awaiting David).** DuckLake: no — it is built for many writers on object storage and would turn 5-minute appends into small parquet files needing compaction plus a Postgres service. Quack: the right long-run design (one server owns each file, writers and readers are clients, replicas go away) but needs a fleet-wide move off 1.4.4; run the half-day trial on a copy now, adopt after 2.0.1/2.0.2. Meanwhile fix the cause of today's failures: side writers and manual jobs should take short write windows (stage in a scratch file, merge in one transaction) and retry for at least one full cycle (~5 min), not 30 s.

**Open.** Whether to do the writer-side fix now; the Quack trial; disk headroom on .71.

## 2026-11-25 (late morning) — Equation view, energy ranking, five causes, Units sort: built in worktrees, merged, live

**Asked.** Rank limits by energy held back; an Equation view explaining each side of the constraint in plain English, reached from the existing binding-hours lists; split "limit on a single plant" into three causes; sort Units by GWh; design how the top five stay current; then "merge it in".

**Produced.** aemo-data-updater master 35e38d4 (RHS tables and `--fill-rhs`, per-constraint energy, equation tables, rankings, notes with fingerprints, area registry, five causes, `network_change_report.py`). This repo 51b517e + 97d15ae (Equation view, Rank by, 12-month rank, five-cause labels and key, Units sort, `NETWORK_SUMMARY_DB` env override). Both were built by delegated agents in git worktrees on a `network-equation` branch and tested on port 5099 against a test summary before merging; the worktrees and branches are now removed.

**Decided.** Top five = the five areas with the most wind and solar energy held back over the trailing 12 months, computed at every rebuild, all limit types. Every constraint gets a template explanation; hand notes are extras tied to a fingerprint of the right side's structure. Area ids are frozen in a registry. `GENERICEQUATIONDESC` is not used (it does not describe rating terms).

**Corrected, do not undo.** The Snowy area's note describes `N::N_CNCW_2`, its lead constraint by energy, not `N::N_SDUT_2`. Interconnector rows read "<name>, flow <direction>" with their own sentence (page side).

**Went wrong.** (1) `--fill-rhs` on the live DB locked the collector's constraint step out for two cycles; recovered by retry, no gap. (2) A route test asserting the old cause label failed against the new live data; test fixed. (3) Disk on .71: 63 GiB free at 10:22 against 187 GiB a day earlier; likely Time Machine local snapshots pinning replica copies, not confirmed. Detail and options in the plan, section 23.

**Open.** Disk actions (David to decide). David's read of the Snowy note. Two DB backups to delete once settled.

## 2026-11-25 (morning) — Network tab live

**Asked.** Go live; go ahead with the equation view's first two stages; consider how the top five should adjust over time.

**Done.** `services:1` restarted at about 09:30 AEDT (Ctrl-C, pgrep confirmed the old process gone, launch line from `restart_dashboards.sh`); up in 2 s; `/network`, `/network/map` (also `range=now`), `/network/causes`, `/network/units`, `/network/now` return 200 in 0.4–1.0 s; `/batteries` 200. tmux `network_test` (port 5099) closed.

**Found.** `/network` already returned 200 on port 5008 before this restart: the 00:15 nightly restart had loaded the Network tab committed on 24 Nov. It was live for about nine hours without David's review. No fault was reported, but the promise "not live until you say" was not kept. See the trap in the state block.

**Open.** SYSTEM.md updated for the Network tab. Equation view stages E0–E1. A worktree for future test-port work.

## 2026-11-25 — Network tab: map stages M0–M3, reference maps, equation view proposed

**Asked.** A map view with stress shown by colour; research a public map of all lines; build it in planned stages; show Port Macquarie–Herons Creek; a folder of reference maps per region; then add the map as a subtab. Also: rank limits by energy held back and plan a view that explains constraint equations in plain English.

**Produced.** On the Studio (`snakeplay/AEMO_spot/analysis_code/network_map/`): GA Electricity Infrastructure download (3,147 lines, 1,866 substations, 430 power stations; CC BY 4.0, stated in the service metadata), unit coordinates from open-licensed sources (97% of wind/solar/battery MW), an area-to-line matcher plus hand file, a review page with lightbox (https://claude.ai/artifact/WqgRG53Ba18VfA98HemVnv), reference maps in `AEMO_spot/reference/network_maps/`, and the export of `network_geo.json`. Here: the Map subtab (commits 14195b2, e942961 by the delegated agent, 18ba109 a zoom fix), 33 new tests.

**Decided.** Open Electricity's facility file is CC BY-NC and is not shipped; it was used only as a cross-check. Stability limits get no coloured line, only a reference line when their area is selected. Lines are never all drawn at once; the 220 kV+ network is a legend toggle, off by default.

**Corrected, do not undo.** Port Macquarie–Herons Creek is in GA as part of "Port Macquarie to Taree" with the place spelled "Heron Creek"; the section is cut into `hand_line_geoms.json`. Search GA by location when a name search fails.

**Went wrong.** The tmux session `network_test` and its server were gone when the zoom fix was deployed (cause not found; the page had answered minutes earlier). Restarted with `tmux new-session -d -s network_test -c ~/aemo-redesign/src/aemo_dashboard/web "<venv python> -m uvicorn app:app --host 0.0.0.0 --port 5099"`.

**Open.** David's review of the whole Network tab on 5099, then restart `services:1` to go live. Decisions on the equation view (plan section 19). `network_geo.json` is hand-copied. SYSTEM.md not yet updated for the map (do it at go-live).

## 2026-11-24 (evening) — Network congestion Phase 3: Network tab built, on test port

**Asked.** Go ahead with Phase 3. Mid-build David said the cause labels "unit specific" and "system normal" were not clear.

**Produced.** (1) Summary builder in `aemo-data-updater` (`src/aemo_updater/network_summary.py`, `scripts/build_network_summary.py`, `config/network_area_names.csv`; commits d67f3f6, 804ba28, 1b82dac, 06027e7): reads the two readonly DBs, writes `network_summary.duckdb` whole in about 6 s; cron `11,26,41,56 * * * *`, log `logs/network_summary.log`. (2) `web/network.py` and routes in `app.py` (commits 2b6ed6b, 91176c8, c058baf, d9d28ad): TABS entry after PASA, CSS added to the shell style line, routes `/network`, `/network/hotspots`, `/network/area`, `/network/causes`, `/network/units`, `/network/unit`, `/network/now`. `tests/web`: 203 pass. Coding delegated; reviewed, run and screenshotted here (1400 px; the agent checked 390 px).

**Decided.** Summaries live in their own file so page loads are 0.1–0.4 s and nothing contends with the collector's lock. Hotspot areas group constraints by shared unit set (David's choice). Causes display as "Network as built", "Equipment outage", "Limit on a single plant", with a key on Hotspots and Causes; stored values are unchanged ('System normal', 'Outage', 'Unit-specific limit'). Cost is curtailment while constrained valued at RRP (negative as zero), because AEMO marginal values reflect floor bids and violation penalties. The Now page shows "at violation penalty" for |marginal value| >= 100,000.

**Checked.** Builder reproduces the Phase 0 battery counts exactly (BRDDBES1 7,180 etc.). Hotspots, Causes, a unit page and Now viewed in a browser with no console errors.

**Open.** David's review, then restart `services:1` to go live. "MW in constraints" is too broad for large areas; dollar values are driven by a few spike days; no NEM-wide "hours with any constraint binding" measure; subtab links do not carry region/period. Listed in the plan, section 14.

## 2026-11-24 (afternoon) — Network congestion Phase 2: live collection deployed

**Asked.** Go ahead with Phase 2.

**Produced.** In `aemo-data-updater` (commits 3428a74, 5300ad4, 37cf8ca, 848df2c, 22708a3; coding delegated, reviewed and run here): `store_dispatchis`, `connect_with_retry`, snapshot replace and outage upsert in `constraints_store.py`; `collect_and_store_constraints` + `_copy_constraints_to_readonly` in `unified_collector_duckdb.py` (one guarded block after bids; no existing method changed); `scripts/constraints_repair.py`; `scripts/refresh_network_outages.py`; `backfill_constraints.py --auto`. 89 tests pass; `test_collector_regression.py` and `test_dispatchis_cache.py` pass unmodified.

**Deployed.** Initial repair filled 1–24 Nov (6,778 intervals from ARCHIVE daily zips and CURRENT, all recovered). Collector restarted 14:31 AEDT; first cycle: all feeds normal, `constraints: +`, 12 files stored, replica copy 0.8 s. Three cron lines added (backup `~/tmux_files/crontab.bak_pre_constraints_20261124`). Ledger complete 1 Jul 2024 → present. DB backup before Phase 2: `constraints.duckdb.bak_pre_phase2_20261124` (delete once settled).

**Went wrong, no harm.** The restart was meant to wait for a cycle to finish; the wait loop broke when the previous "Waiting" line scrolled out of the pane, so Ctrl-C landed as a cycle ended (after the replica copy). The process exited cleanly and pgrep confirmed it before the start command was sent. For next time: detect cycle end from the collector's log line count, not by comparing the last matching pane line.

**Decided.** Constraints follow the bids pattern (own file, own short-lived connection, own replica) so nothing here can fail a price or SCADA merge. Repair is a separate script and cron, not part of `weekly_integrity.py`, to leave that proven code alone. A cold start stores the newest 12 files; the daily repair covers the rest.

**Open.** See state block. First true live-versus-archive reconcile is December 2026 data, when its archive appears.

## 2026-11-24 (midday) — Network congestion Phase 1: history backfill into constraints.duckdb

**Asked.** Group hotspots by the set of units held back; proceed.

**Produced.** `aemo-data-updater`: `src/aemo_updater/constraints_store.py` (schema, anti-join loaders, views `unit_binding` and `local_price_computed`), `scripts/backfill_constraints.py`, 27 tests in `tests/test_constraints_store.py` and `tests/test_constraints_backfill.py` (commits 504cac1, 36085ee; coding delegated, verified here). Backfill run in tmux `constraints_bf` (now ended): 142 months, 55 minutes, 0 failures, log `~/aemo_production/logs/backfill_constraints_20261124.log`. New file `~/aemo_production/data/constraints.duckdb`: 5.41 M binding rows, 245,664 intervals (complete), 10.4 M local price rows from Aug 2024, definitions from Jan 2015, outage and DUDETAILSUMMARY snapshots for Oct 2026.

**Checked.** Interval ledger equals the expected count. Broadsound Sep-Oct discharge-limited intervals = 7,180, the Phase 0 figure. prices5 was current at the end of the run; a 20 s pause after each large download was enough to avoid nemweb rate limiting.

**Decided.** Binding rows only; definitions swept from 2015 because the monthly files are incremental; pre-2015 months (whole-month zips) skipped.

**Open.** Phase 2 go-ahead. 2013-08 and 2013-11 definitions (two network constraints: SVML_ZERO, N_X_MBTE_3A). Outage rows are never updated once loaded — fix before live outage collection. 4,586 repeated invocations in `genconsetinvoke`. SYSTEM.md now lists the new database.

## 2026-11-24 (later) — Network congestion Phase 0: proof on two months of archive data

**Asked.** Go ahead with Phase 0; history from 1 July 2024, with more history as a planned post-build addition.

**Produced (all on the Studio, no change on .71).** Sep-Oct 2026 MMSDM tables loaded to a scratch DuckDB; four scripts in `AEMO_spot/analysis_code/congestion_phase0/`; five charts in `AEMO_spot/pngs/congestion_phase0/` (hotspots under two grouping rules, causes, unit league, one unit page). Results and scope changes are section 11 of the plan.

**Gates.** G1 passed: our join reproduces AEMO's DISPATCH_LOCAL_PRICE adjustment in 99.7% of 1.28 million unit-intervals. G2 passed: battery constraint exposure matches NEMPulse within about 1% for five batteries, 20 of 25 constraint counts exact. Rule: positive energy weight on a binding <= network constraint is discharge-limited; exclude `F_`, `#`, `$` constraints.

**Found, and must carry into the build.** (1) GENCONDATA, SPD*CONSTRAINT and GENCONSET monthly files are incremental: only versions effective that month. The definitions backfill must sweep the archive from 2015; 2012-2014 exist only as whole-month zips. (2) Constraint weights are keyed by connection point; DUDETAILSUMMARY is needed to reach DUIDs. (3) MARGINALVALUE is not a cost measure (floor bidding and violation penalties); cost must come from curtailed energy x RRP via `curtailment_duid5`. (4) nemweb drops connections on large archive files; use curl with retries.

**Open.** G3 (David picks grouping and layout). 23,208 unit-intervals where we compute an adjustment and AEMO publishes none (Pelican Point, Torrens B, some wind farms). A weighting rule for "units behind" a constraint.

## 2026-11-24 — Network congestion: assessment of NEMPulse, use plan and collector scope (no code)

**Asked.** Whether the NEMPulse site and its MCP server give data we lack, especially on network congestion; then a plan for how constraint data would be used (dashboard page, model) and a scope for collecting it.

**Found.** NEMPulse (`https://nempulse.com.au/mcp`, no auth, 14 tools) is battery-only, gives constraint exposure as percentages over 30+ day windows, and has no marginal values or interval data. Its source is public AEMO data that we do not store: the dashboard databases have no constraint tables. The DispatchIS file the collector already downloads each cycle contains `DISPATCH,CONSTRAINT` (1,065 rows in the 24 Nov 08:55 file, 25 binding) and `DISPATCH,LOCAL_PRICE` (117 units with AEMO's own local price adjustment); only PRICE, INTERCONNECTORRES and REGIONSUM are parsed. `Reports/Current/Network` carries NETWORK_OUTAGEDETAIL and NETWORK_OUTAGECONSTRAINTSET (outage to constraint set). Definitions (GENCONDATA, SPD*CONSTRAINT, GENCONSET) exist only in MMSDM monthly, latest 2026_10.

**Produced.** `snakeplay/AEMO_spot/plans/congestion_data_plan.md`: questions answered, a four-subtab Network page (Hotspots, Causes, Units, Now), four uses in the forecasting model, sources, storage design, phases with gates G1-G4, decisions and risks.

**Decided (proposed).** Separate `constraints.duckdb` on the bids pattern, so the per-cycle copy of `aemo_test.duckdb` does not grow. Store binding rows only plus an interval ledger. Phase 0 is a proof on the Studio before any collector change. Predispatch constraints, MCC and a map are out of scope for now.

**Open.** David to approve Phase 0 and the history start (proposed 1 Jul 2024). When DISPATCH_LOCAL_PRICE history begins is unchecked.

## 2026-11-17 — Power outage: .71/.68 down ~16 h, catch-up repair first live use

**Asked.** Check and monitor recovery of nem-dash (.71) and JohnsM2 (.68) after a power failure.

**Found.** Both machines rebooted about 07:58 AEDT. On .71 all 15 `services` windows came back from the `@reboot` start script, the cloudflared launchd job was running, and the collector was current by 08:15. On .68 the launchd jobs com.itk.django, nginx, panel and aiindicators were running. Public hostnames nemgen, bids, spot_fcst and ai_dash answered 200.

**Data gap.** The collector missed 190 five-minute intervals (16 Nov ~15:35 to 17 Nov ~07:45 NEM). `catchup_repair.py` fired at 08:17 (its first live trigger): 1,104 missing, 1,073 recovered, 31 remaining, emailed. The 31 were mostly rooftop30 (16 Nov 14:00–22:00, not yet in the files fetched at 08:17) and two scada5 intervals that returned HTTP 403 from CURRENT, plus their scada30 slot. The script then stayed silent because the holes were in its 24 h attempted ledger, which is the intended design. A manual `weekly_integrity.py --no-email` at 08:51 found 20 holes and recovered all 20; the replica copied at 08:56 shows zero gaps from 16 Nov 12:00 onward in prices5, scada5, transmission5, scada30, rooftop30, prices30 and demand30.

**Open.** A second attempt about an hour after the first would have filled these without anyone stepping in; consider a shorter retry for the first retry only.

## 2026-11-13 (late morning) — Automatic repair after a collector catch-up

**Asked.** Run the repair automatically after a catch-up and email a summary. Do not interfere with the collector, which runs reliably, or introduce artefacts.

**Produced.** `aemo-data-updater/scripts/catchup_repair.py` and `tests/test_catchup_repair.py` (13 tests: hole detection, waiting while behind, newest labels ignored, 12 h window, once per hole, 24 h expiry, 04:00–05:00 quiet, two-hole threshold, end-to-end `main()` with a fake integrity script). Commit 7d28e36 in aemo-data-updater. Cron line `2-59/15 * * * *` added to .71's crontab; backup at `~/tmux_files/crontab.bak_pre_catchup_20261113`. A live run against the replica found no holes and exited silently.

**Decided.** A separate cron job rather than a change to the collector loop: the collector is untouched, the watcher reads only the read-only replica, and the existing integrity script does every write with its proven lock handling. Trigger on holes, not on reading the collector log, so it also catches holes from any other cause. Watch only the seven tables the collector keeps current every cycle; lagging feeds (curtailment5, rooftop30, demand30) would give false triggers and are covered once the integrity run starts. Threshold two holes: over the previous 14 days these seven tables had one hole (scada5 12 Nov 02:45, never published by AEMO), which would otherwise have sent a needless 3 a.m. email.

**Open.** None from this change. If an outage ends while it is 04:00–05:00 host time, the repair waits until the 05:02 run.

## 2026-11-13 — Power outage: reboot of .71/.68/.69, collector catch-up, integrity repair

**Asked.** After a power outage, watch the servers come back, confirm the dashboards run, and confirm the backfill and integrity check.

**Found.** .71, .68 and .69 all rebooted at about 08:30 AEDT; the Studio stayed up. On .71 `start_services.sh` (@reboot) created all 15 `services` windows; ports 5008, 5009, 8081, 5202, 5500, 8095, 8098, 5201 answered. On .68 the launchd jobs (django, nginx, panel, aiindicators) came up; 8089 and 8092 answered. nemgen, spot_fcst and ai_dash returned 200 through Cloudflare. .69 runs no services. Data stopped at 06:10 NEM (scada5 06:05). The collector's first cycle (08:30) ran before the network was up ("No route to host") and wrote nothing new. From the 08:35 cycle it fetched 12 files per feed. Those were the newest 12, not the oldest, so prices5/transmission5/bdu5/curtailment_regional5 06:15–06:40, scada5 06:10–06:35, scada30 06:30 and prices30/transmission30 06:30 and 07:00 were left empty while later intervals filled. The 04:17 daily integrity run predates the outage, so nothing automatic would have repaired this until 04:17 the next day.

**Produced.** `weekly_integrity.py --email-policy always` at 08:48: 36 missing, 35 recovered (from CURRENT, one scada interval from ARCHIVE), emailed. The one remaining is scada5 12 Nov 02:45, which predates the outage, is absent from CURRENT and ARCHIVE, and will go to the ledger after 4 days. A `--check-only` run straight after still showed 36 missing because it surveyed before the collector's next replica copy; the 08:55 copy put `aemo_readonly` at 0 missing for 05:00–07:30 NEM in every 5- and 30-minute table.

**Open.** After downtime longer than one 12-file batch, the collector leaves holes behind its newest files. Either fetch oldest-first when the backlog exceeds the batch, or have the collector run the integrity repair after a cycle that found a backlog (or once at startup). Until then, run `weekly_integrity.py` by hand after any outage.

## 2026-11-05 (late afternoon) — Battery economics and the solar price table (analysis, no dashboard code)

**Asked.** (1) Is A$0.4m/MWh right for a 4-hour battery in 2026? (2) What daily spread per MWh of capacity earns WACC, capital only? (3) A table of utility and rooftop solar, last 90 days vs the same 90 days a year earlier; then utility solar FWA added; then rooftop/total swapped for grid battery charging; then a PNG for LinkedIn.

**Found — capex.** GenCost 2025-26 final (Jul 2026) A$385/kWh for a 4-hour battery (via Energy-Storage.News; not checked against the report's appendix table). LP `scenario_costs_base_v3.json` 2026 vintage A$1.382m/MW = A$345k/MWh (falls to A$259k by 2030). Kemmerton stage 1 (WA, Dec 2024) about A$303k/MWh; Eraring stage 2 (2024) A$436k/MWh. Modo global 4-hour median 2026 US$201k/MWh. Answer given: A$0.3–0.4m/MWh, about A$0.35m central; 0.4 is the top of the range for a 2026 commitment.

**Found — capital-only hurdle.** Net margin needed per MWh of capacity per day = capex × CRF ÷ 365: at A$350k, $77 (5%/20 yr, the LP's CRF 0.0802), $90 (7%/20), $105 (7%/15), $112 (8%/15). At one cycle a day, 82.5% discharge/charge and a $30 charge price, that is a simple spread of about $83–118. Realised, 5 Nov 2025 – 4 Nov 2026, energy arbitrage at spot only, net per MWh of storage per DUID-day: NSW $25 (0.42 cycles/day), QLD $44 (0.64), VIC $43 (0.61), SA $78 (0.55), NEM $40 (0.54 cycles, 82.5% discharge/charge). The shortfall is cycling, not spread. Excludes FCAS, contracts and LTESA/CIS; includes commissioning units, which depress both measures.

**Found — solar, 8 Aug – 5 Nov 2026 vs 8 Aug – 6 Nov 2025 (52 weeks back).** Utility solar GWh NEM 4,270 → 5,159 (+21%); rooftop 7,825 → 8,490 (+9%). Clear-day peak (p99) utility +16%, rooftop +10% in every mainland region, so rooftop energy growth below capacity growth = a less sunny spring (QLD rooftop energy +3%). SA utility solar −19% with every farm down (Bungala 1/2 −28%/−23%) and SA solar curtailment down (141 → 119 GWh), so not curtailment; cause not established. Utility solar FWA (own-region RRP, output clamped at 0): NEM $17.7 → $41.6, NSW $23.8 → $56.7, QLD $7.9 → $31.7, VIC $18.9 → $21.6, SA $28.6 → $35.7. Share of utility solar output at negative prices NEM 55% → 24% (NSW 48% → 11%). Grid battery charging GWh: NSW 112 → 597, QLD 143 → 518, VIC 184 → 401, SA 112 → 176, NEM 552 → 1,692.

**Produced.** `snakeplay/research_pngs/battery_charging_vs_solar_90d_20261105.py` writes `_linkedin.png` (cream canvas: LinkedIn dark mode puts transparent images on near-black) and `_transparent.png` (house rule). Columns: extra utility solar GWh, extra battery charging GWh, solar FWA 2025 to 2026, solar FWA change. Title states the periods; it makes no claim, because charging grew less than solar in VIC and about the same in QLD.

**Decided.** Matplotlib reads a pair of `$` as mathtext: escape as `\$` in table text. The → glyph is missing from the installed fonts; use "to".

**Open.** Rerun the realised-earnings comparison on batteries in commercial operation for the whole year (offered, not done). Why SA utility solar output fell (outages, plant performance or weather in the north).

## 2026-11-05 (afternoon) — Batteries › Time of day and Demand tab live on 5008

**Asked.** Put the battery time-of-day prototype in as a subtab of Batteries and the demand time-of-day prototype in as a main tab.

**Produced.** `app.py`: TABS gives batteries subtabs Fleet / Time of day; `/batteries` and `/batteries/fleet` serve the existing page with the subtab strip on top; `/batteries/tod` has single-select Region (NEM, NSW, QLD, VIC, SA) and Period (7D–1Y) pills. New top-level `("demand", "Demand", [])` after Prices; `/demand` takes region (incl TAS), range, `base` (comma list op,total; never empty), `chg`/`pump`/`dis` (1/0; defaults 1/0/0), rendered as dashboard pill bars (Demand and Storage bars are toggles carrying all other params). `"demand"` added to the flat-route skip list. Module CSS scoped under `.btod`/`.dtod` with 24 px side padding, injected by `_render_shell`. Demand legend names shortened to "Operational · this period" etc. (the subtitle carries the date ranges; storage options go in the top panel's axis title) because long names were clipped. New `tests/web/test_tod_routes.py`; `tests/web` 142 passed. Checked in a browser on 5099, then `services:1` restarted with the standard launch line; all new routes 200 on 5008, `/prices` and `/pasa` still 307 to their default subtabs as before. Integration code written by a Sonnet subagent from a spec; reviewed, browser-tested and the padding/legend fixes made in the main session. Prototype tmux sessions `battery_tod`, `demand_tod`, `test5099` stopped. Backup `app.py.bak.pre_tod_20261105`.

**Decided.** Battery Fleet and Time of day do not share the region param (Fleet is multi-region, Time of day single). Shell teal pills replace the prototypes' purple/blue.

**Corrected — do not undo.** `_build_url(base, /, **params)`: without the `/`, `_build_url(url, base="op,total")` raises "multiple values for argument 'base'".

**Open.** Sunny-days-only filter for the Demand tab (separates weather from trend: QLD Oct 2026 rooftop fell 9% on a cloudier month while clear-day peak rose 7%). Optional modelled household-battery component (CER capacity × 8–10 kWh/day × self-consumption profile), flagged as an estimate. Median price option. Phone-width legend.

## 2026-11-05 (midday) — Reading the demand view: household batteries and the QLD rooftop drop (analysis, no code)

**Asked.** How to think about household battery charging, which the dashboard does not show; then whether QLD's fall in rooftop PV over the last 30 days, plus household charging, means more operational supply was needed.

**Found — where household batteries sit.** `rooftop30` is AEMO's estimate of PV generation, not exports, and OPERATIONAL_DEMAND is grid-supplied load. A home battery charging from its own PV cuts exports, so it raises operational demand; discharge lowers it in the evening. So Δ operational at midday = Δ underlying consumption − Δ rooftop + Δ household charging, and "Total" (operational + rooftop) counts household charging as load. Neither line separates it.

**Found — size (rough).** Cheaper Home Batteries Program: about 12.4 GWh validated in its first year to 30 Jun 2026, about 0.9 GWh/month registered Jul–Sep, so about 15 GWh nationally under the program (incl WA) and about 11–13 GWh more than a year earlier. Daily throughput is capped by overnight household load (8–10 kWh), not battery size, so about 4 GWh/day more NEM charging, about 0.6–1 GW extra over a 5-hour midday window; NSW (about a third of installs) about 0.3 GW. NSW 30 days, 10:00–15:00: grid batteries +784, household about +300 (estimate), pumps −168, so storage about +900 MW against rooftop +799 MW, consistent with the midday floor rising from about $10 to $75. Shape check: NSW operational demand this year sits above last year from about 06:30 to 12:30 and below from about 13:00, which is what self-consumption batteries (charge from first surplus, full by early afternoon) would produce.

**Found — QLD rooftop drop is weather.** QLD 30 days, 10:00–15:00: rooftop −517, operational +232, grid battery charging +473, pumps −145, so grid-supplied load about +560 MW; utility solar +61, wind +159; spot +$65. QLD1 rooftop is consistent across the 2026 format change (prior window QLD1 equals QLDC+QLDN+QLDS to the MW). Clear-day rooftop peak (p99) up 7% Oct on Oct (5,259 against 4,905 MW; Sep +13%) while the October average fell 9% (1,222 against 1,344 MW): more capacity, fewer sunny days. Utility solar shows the same (p99 +13%, midday output only +61 MW, about 200 MW short of what the extra capacity would give in last year's weather). So the cloud raised operational demand and cut utility solar at the same time; dispatchable supply plus imports met about 340 MW more at midday. Cloudy days also cut household charging. The lasting part is storage charging (grid and household); the rooftop and utility solar shortfall reverses in a sunny month.

**Found — data note.** rooftop30 holds 50 rows at 0 MW with `type = MEASUREMENT` (all five regions) at 00:30–04:30 on 13 Oct and 03:00 on 20 Oct 2026. Night hours, so no effect on any figure; not investigated further.

**Decided.** These are estimates for reasoning, not dashboard numbers. The household-battery size rests on CER/press figures (energyxai to 30 Jun 2026, ESS News Sep 2026, Energy-Storage.News Aug 2026) and an assumed 8–10 kWh/day throughput.

**Open.** Sunny-days-only comparison (days with rooftop above about 80% of the month's clear-day peak, both years) to separate weather from trend and estimate how much household charging depends on the weather. Modelled household charging/discharge line from monthly CER capacity by state, flagged as an estimate. Compare with AEMO's 2026 ESOO/IASR estimate of home battery operation.

## 2026-11-05 (late morning) — Demand time-of-day prototype (port 5096)

**Asked.** A second small dashboard: demand by time of day for the same regions and periods, with a line for the same period a year earlier, checkboxes for total demand, operational demand and whether to include charging. Purpose: see whether storage charging or other demand changes explain the change in price.

**Produced.** `src/aemo_dashboard/web/demand_tod.py` and `demand_tod_app.py`, tmux session `demand_tod`, `uvicorn demand_tod_app:app --host 0.0.0.0 --port 5096`. Components per half-hour slot (mean MW over the window): operational demand (`demand30.demand`), rooftop PV (`rooftop30`, parent regions only), battery charging and discharge (scada30, Battery Storage), pump load (scada30 for PUMP1, PUMP2, SNOWYP, SHPUMP, KIDSPHL1/2, which carry fuel NULL). Checkboxes: operational and/or total (operational + rooftop) as the base lines; add battery charging, add pump load, subtract battery discharge. Three panels sharing the time axis: demand lines (solid this period, dashed a year earlier), spot price both years (NEM demand-weighted by operational demand), and the stacked year-on-year change in each component the checkboxes include, with a net line. Table: each component's mean this period, a year earlier, and the change all day, 10:00–15:00 and 17:00–21:00. All 30 region × period combinations run in 0.2–0.5 s with no missing slots in either window; regional changes sum to the NEM change.

**Decided.**
- Year-earlier window is 52 weeks back so 7D compares the same weekdays; YTD uses the same calendar span a year earlier.
- Pump load is its own checkbox (default off): it is storage charging like the batteries, and Tumut 3 alone pumps up to about 590 MW.
- The form posts back to `/` with `HX-Request`, which returns only the content; the URL carries every setting, and `v=1` marks a submitted form so unticked boxes are not replaced by defaults.

**Found (NSW, 30 days to 5 Nov 2026 vs a year earlier).** At 10:00–15:00 operational demand −361 MW and rooftop PV +799 MW, battery charging +784 MW, pump load −168 MW, spot +$119/MWh (midday floor from about $10 to about $75). At 17:00–21:00 battery discharge +643 MW, spot −$33/MWh. The view is demand-side only; supply changes (outages, fuel prices, bidding) are not in it.

**Open.** Price panel uses the mean, so single spike days (15:00 this year) dominate a slot; a median toggle would separate the floor from the spikes. Legend sits to the right and is cramped at phone width. Whether either prototype goes into `app.py`.

## 2026-11-05 (morning) — Battery time-of-day prototype (port 5097)

**Asked.** A time-of-day view of battery charge and discharge, with period (7D/30D/90D/YTD/1Y) and region (NEM, states) selectors and charge/discharge prices on a second axis. Build it standalone first; it may be added to the main dashboard later.

**Produced.** `src/aemo_dashboard/web/battery_tod.py` and `battery_tod_app.py`. 48 half-hour slots from scada30 × duid_mapping (fuel Battery Storage): average discharge MW above zero, charge MW below. Charge and discharge prices are volume-weighted (each DUID's MW × own-region RRP ÷ MW) per slot; the spot reference line is regional RRP, demand-weighted for NEM. Tiles: GWh charged and discharged, discharge ÷ charge, average charge and discharge price, spread, net energy revenue. Queries run in 0.05–0.2 s for a year, so no caching. Served from tmux session `battery_tod`: `uvicorn battery_tod_app:app --host 0.0.0.0 --port 5097`.

**Decided.**
- Slots are labelled by interval end, like the rest of the dashboard; the 00:00 label is plotted at 24:00.
- A slot's charge or discharge price is left off the chart when that side runs below 10% of its peak MW (`MIN_VOLUME_SHARE`). Over 90 days the NEM fleet discharges about 70 MW at 15:00 and earns about $800/MWh on it, which set the price axis and flattened the evening prices. The tiles still include every MWh.
- TAS dropped from the region pills: duid_mapping has no TAS batteries.

**Corrected — do not undo.** The plot div id is unique per render. With a fixed id, htmx's settle step copied the old element's attributes onto the new div and Plotly drew a garbled chart after a pill click (unstyled modebar, axis titles spread down the page). `app.py` already uses timestamped ids for the same reason.

**Open.** Whether and where to add it to `app.py` (Batteries subtab or Generation mix › Time of day). No tests yet in `tests/web/`.

## 2026-10-23 — NEMweb publishing stall 12:30–13:35; collector caught up; scada30 label rebuilt

**Asked.** dash_services emailed stale-data alerts (scada5, prices5, transmission5 over 45 min). Is it the collector or AEMO? Then: poll every 15 min, make sure the backfill lands, run the integrity check.

**Found.**
- Collector healthy: cycles every 5 min, no errors, DB matched the newest NEMweb files (DispatchIS 12:30, Dispatch_SCADA 12:25 NEM time). Every NEMweb Current feed (DispatchIS, SCADA, TradingIS, P5MIN, PredispatchIS, Dispatch_Reports, Operational_Demand, Market_Notice) stopped at the same point, seen identically from .71 and the Studio.
- The aemo.com.au NEM dashboard kept updating (13:25): it is fed by the visualisations API (`visualisations.aemo.com.au/aemo/apps/api/report/ELEC_NEM_SUMMARY`), which had 13:25 while NEMweb had 12:30. Open Electricity (NEMweb-fed) stopped at 12:25 and forward-fills its price after that. No market notice about the stall.
- NEMweb resumed by 14:40 AEDT (13:40 NEM) with every 12:35–13:35 file present. The collector worked through the backlog at 12 files a cycle; all 5-minute tables complete from 12:00 by 14:48.
- scada30 12:30 was left empty: the 12:30 scada5 file arrived in a cycle after the 13:00 and 13:30 endpoints were built, and `collect_30min_scada` only looks past `MAX(scada30)`. The integrity repair did not rebuild it either (it rebuilds a derived label only when it inserted a 5-minute row).

**Produced.** Integrity run 14:51 (`--email-policy always`, emailed): 0 recovered, scada30 1 and rooftop30 1 remaining. Rebuilt scada30 12:30 by hand under `acquire_primary`: AVG(scadavalue) over 12:05–12:30 per DUID, anti-join insert, 517 rows (all six scada5 intervals had 517 DUIDs). rooftop30 13:30 arrived on its own with the next rooftop file. Check-only at 15:08: every table 0 missing except rooftop30 20 Oct 03:00, which predates the stall, is absent from AEMO's file, and will go to the ledger once older than 4 days.

**Decided.** No fallback to the visualisations API: it has regional price and demand but no unit SCADA, and this was a one-hour stall.

**Open.** Fix the scada30 catch-up bug: build any endpoint whose six scada5 intervals are complete and which has no scada30 row, rather than only endpoints past the max; or have `gap_repair` survey derived labels against complete 5-minute windows. prices30/transmission30 re-aggregate a trailing window each cycle and were complete this time.

## 2026-10-13 (evening) — futures refresh; 2029–30 contracts restored

**Asked.** Merge the latest NEM-Review weekly futures export into `futures.csv`.

**Found.** The export (and the 29 Sep one) carries the 16 newest contracts (NSW/QLD/SA/VIC 2029 Q3–2030 Q2) only as daily 17:00 rows; the weekly 00:00 rows leave them blank. The 29 Sep update kept only weekly rows, so `futures.csv` had no 2029–30 prices after 13 Aug. NEM-Review's weekly value stamped Sunday D is the mean of the Mon–Fri trading days before D: rebuilt from daily rows it matched the stored 2 Aug and 9 Aug values exactly for all 16 contracts. Each export also ends with a part-week row stamped on the export date (30 Jul Thu, 13 Aug Thu, 29 Sep Tue were in the file next to the full weeks).

**Produced.** `~/futures_updates/build_futures_update.py` builds `futures_update_2026_10_13.csv`: export weekly rows to 11 Oct plus weekly means of the daily rows from both raw exports, 16 Aug–11 Oct (9 weeks, 5 days each). Backup `futures.csv.bak_20261013`; dropped the 30 Jul, 13 Aug and 29 Sep part-week rows; merged with `update_futures.py`: 318 → 320 rows, to 11 Oct 2026. Raw export kept as `nemreview_raw_2026_10_13.csv.raw`. NSW 2029 Q3 108.00 and NSW 2027 Q1 101.84 for the week to 11 Oct. Dashboard reads the CSV per request, no restart.

**Open.** David is checking whether NEM-Review can export those contracts weekly. Six older mid-week rows (12 Mar, 18 Mar, 30 Apr, 8 May, 5 Jun, 3 Jul 2026) are the same part-week kind and were left in.

## 2026-10-13 (afternoon) — integrity check extended to all 12 base tables, daily, no collector stop

**Asked.** The outage at 01:05-07:10 left holes in bdu5, demand30, rooftop30 and curtailment_regional5 that the weekly check did not survey, and two bugs in its collector stop/start. Extend survey and repair to every collector-written table, fix the lock handling, run it daily.

**Found.**
- Production held 458 bdu5 and 512 curtailment_regional5 missing intervals, nearly all isolated singles and short runs from Jan-Oct 2026 (Feb-Mar worst), none of them surveyed before. rooftop30 had 178 (172 from Aug-2024 to Aug-2025, before nemweb ARCHIVE starts), demand_less_snsg had 20 NULL rows from 11 Oct, and scada30 had 2 absent labels.
- `pgrep -f unified_collector_duckdb` matched the ssh shell that ran the script, and `stop_collector(150)` is shorter than one collector cycle. The start command typed after a failed stop queues in the collector's terminal.
- The collector closes its DuckDB connection for the 4.5 min sleep and retries a lock conflict for 30 s (`_open_conn`), so stopping it is unnecessary.
- The host clock follows Sydney daylight saving (AEDT, UTC+11) while every settlementdate is AEST (UTC+10). The old survey compared `datetime.now()` to NEM timestamps, which made each table look an hour behind from October to April. The new survey uses `nem_now()`; `tests/test_gap_repair.py` was changed to match.
- Operational_Demand_Less_SNSG CURRENT holds every file since 30-Jan-2025; Next_Day_Dispatch CURRENT holds one daily zip back to Sep-2025 (the monthly ARCHIVE zips are 230 MB); ROOFTOP_PV MEASUREMENT files are stamped 30 minutes after the interval they hold.

**Produced.** Repo commit 14b2dde (`aemo-data-updater`): per-table config in `gap_repair.py`; survey of all 12 tables plus the SNSG column; repair from CURRENT/ARCHIVE (MMSDM for prices5/scada5 only); anti-join inserts; `acquire_primary()` replaces stop/start; precise collector match and a 600 s stop wait kept behind `--stop-collector`; known-unreachable ledger; email policy (Sunday always, other days only when something was missing); 124 offline tests in `tests/test_integrity_all_tables.py`. Live parsers were checked against production rows for the new feeds through both CURRENT and ARCHIVE (0 value mismatches). First production run inserted 2,245 bdu5, 2,515 curtailment_regional5, 30 rooftop30 and 516 scada30 rows and filled 20 demand_less_snsg; the collector was not touched. Crontab now `17 4 * * *` (backup `~/aemo_production/logs/crontab.bak_20261013`).

**Decided.**
- Lock by waiting for the collector's gap, not by stopping it: no keystrokes into its terminal, and the insert takes seconds against a 30 s tolerance. The replica-copy check (replica mtime equals primary mtime, no `.tmp`) stops a write landing inside the collector's close-then-copy window.
- Gaps older than 4 days that survive a repair go to the ledger (daily runs ignore them, Sunday retries them) instead of capping the survey window: the full-history survey takes under a second.
- curtailment5/curtailment_duid5 are repaired from Next_Day_Dispatch CURRENT only. The collector's parsers fuse download and parse, so `_parse_nextday` mirrors them line for line and a test runs both on one synthetic file.
- prices30/scada30/transmission30 are not downloaded; a (label, key) row is replaced only when a 5-minute row for it was newly inserted.

**Corrected — do not undo.** Survey time is NEM time. 30-minute labels are interval-end. Inserts are anti-joins; never reintroduce the DELETE-range-then-INSERT of the legacy backfill functions. The SNSG NULL check starts at the first non-NULL value and ignores the newest 3 h (the collector fills the column a cycle later).

**Open.**
- The first Sunday run (18 Oct) is the first full retry of the ledger.
- 8 failures and 4 errors already present in `tests/` (alerts SMTP sink, nemweb URL checks, `test_collectors.py` fixtures) are unrelated and untouched.
- The initial survey reads the replica, which can be up to one collector cycle stale after a repair; the after-survey reads the primary under the lock.
- `repair_after_outage.py`, `recalc_30min_duckdb.py` and the one-off scripts in `~/aemo_production` still use the shifted 30-minute bucket and DELETE-range inserts; none is scheduled.

## 2026-10-10 (evening) — PASA Now: live availability, region filter, supply-impact strip

**Asked.** The Now subtab showed 7,039 MW of coal out, which looked high: test it against actual generation. Then: fix "now", fix the region selector, and show the % of coal out in the selected region, to judge how far outages affect supply and price.

**Found.**
- SCADA agreed with the tab. All 10 coal units at 0 MW PASA availability generated 0 MW over 24 h, and the 4 partly derated units generated at or below their declared availability. Coal fleet 21,255 MW, output 12,616 MW at 18:30. GSTONE1 was at 0 MW but declared available (economic shutdown, correctly not counted).
- ST-PASA starts at the next trading day, so the "now" interval came from the previous day's run (about 30 h old). ER01 showed 66 MW available while at 0 MW.
- On Now, only the 7-day chart applied the region; the bars and units table were always NEM-wide.
- Live unit availability exists in `PDPASA_DUIDAvailability` on NEMweb Current: same columns as ST-PASA, half-hourly, run every 30 min, covering from now to about 04:00 two days ahead. DispatchIS and P5MIN carry no unit rows; `bids.duckdb` `bid_volume5.pasaavailability` lags (next-day bid file).

**Produced.** Outage monitor 3ba6e04: `collectors/pdpasa.py` keeps the latest run only in `outages_pdpasa.parquet` (scheduled every 0.48 h; not fed to the change detector). Dashboard da86780, 9f5d003: `pasa_data.combine_pasa` (PD rows, then ST rows after PD's last interval) feeds the Today tile and Now; region filter on the bars and table; `supply_impact()` strip with per-region coal capacity, coal out, coal % out, scheduled out, demand (`demand30`, latest 30-min) and price (`prices5`, NEM demand-weighted). 130 tests pass. At 18:55 AEST: coal out 7,105 of 21,255 MW (33%); NSW 4,625 of 8,305 MW (56%); scheduled out 10,293 MW, 45% of operational demand; NEM price 131 $/MWh (NSW 166).

**Decided.** Coal % out uses the same 50 MW threshold as the bars, and the denominator excludes mothballed/retired units. Demand is 30-min operational demand because there is no 5-min demand table.

**Open.** "Out as % of demand" sets scheduled MW out against demand, not against required reserve. A price-vs-%-coal-out history needs a stored PD/ST-PASA series, which is not kept (latest run only).

## 2026-10-10 — PASA tab rebuilt; MT-PASA collector fixed and history backfilled

**Asked.** The PASA tab had been a placeholder since the Panel → FastAPI move. Rebuild it: short-term outages affecting prices now (ST-PASA), plus extended outages from MT-PASA.

**Found.**
- The old Panel tab (`aemo-energy-dashboard2/src/aemo_dashboard/pasa/pasa_tab.py`) had five summary figures, outage bars by fuel (the chart the Today tile copied), a generator changes table with notice class and MT-PASA return date, and High Impact Outages tables.
- **MT-PASA collector bug since Feb 2026:** `outage_monitor/collectors/mtpasa.py` `save()` sorted on `RUN_DATETIME`, a column MT-PASA files do not have (they carry `PUBLISH_DATETIME`), so `drop_duplicates(['DUID','DAY'])` kept the existing row and every unit-day stayed at the first value seen (mostly the 9 Feb publish). Any MT-PASA return date shown before 10 Oct (old Panel tab, iOS outages router) was stale. Example: KPP_1 showed 750 MW NODERATINGS for October while it was out.
- ST-PASA has two availability columns. MAXAVAIL is 0 for recallable plant switched off for price reasons; PASA availability is the physical figure. The old tab mixed them.

**Produced.**
- Outage monitor (`~/aemo_production/outage_monitor`, now under local git: f711148 baseline, e37f284 fix + history, ac4ea23 backfill): the snapshot keeps the newest publish per (DUID, DAY); new change-compressed `outages_mtpasa_history.parquet` with `mtpasa_history.py:mtpasa_asof`; new files processed oldest first; backfill of the last publish of each day 1 Oct 2025 → 9 Oct 2026 (321 files, 465k rows, 0.4 MB). Change-detector state seeded so the first corrected run was quiet. Old snapshot kept as `outages_mtpasa.parquet.bak_20261010`.
- Dashboard (aemo-redesign 2f2e602 … bdcf87c): PASA tab with four subtabs; 118 tests in `tests/web` pass. Definitions in SYSTEM.md "Dashboard definitions". Slippage is computed once per worker per history change and warmed at startup in a background thread (cold first load was ~8 s; cached 0.06 s).
- Numbers at 10 Oct (ST-PASA 09:00, MT-PASA 9 Oct 18:00): 10,036 MW of scheduled plant out now (coal 7,105 MW); 45 of 72 tracked outages changed return date over the window; TUNGATIN went from a 2 Sep 2027 return to open-ended this week (unplanned); ER02 11 Oct → 7 Nov; ER01 back 24 Oct; KPP_1 back 20 Oct; 79 units with 7+ day outages ≥ 100 MW in the next 12 months; weekly MW out peaks at 8–9 GW in Oct–Nov 2026.

**Decided.**
- MW out = `duid_mapping` capacity − ST-PASA PASA availability, scheduled fuels only, threshold 50 MW. Wind and solar (report 0) and batteries (rating noise) excluded.
- Planned/Unplanned comes from the MT-PASA unit state (AEMO's own tag), not from the old change-log notice class. The state for "today" comes from the first MT-PASA day on or after today, because a publish starts about 2 days after its publish date.
- Mothballed and retired units are footnoted, not counted (SNUG1 63 MW, POR01 50 MW).
- History holds one publish per day before 10 Oct (backfill) and every publish after.

**Corrected — do not undo.** The MT-PASA sort key is `PUBLISH_DATETIME`. Commit 8d279c2 accidentally added the two `app.py.bak.*` files; c98b522 untracks them (files still on disk, blobs in history).

**Open.**
- iOS API `api/routers/outages.py` (aemo-energy-dashboard2) still reads MT-PASA with the old logic; it now gets current data but has not been reviewed.
- The Transmission "Unplanned" section is empty because the 6 Oct High Impact Outages report leaves `Unplanned?` blank; check a later report.
- History rows for past days keep the state from the last publish that covered them (about 2 days before the day), which can make "Out from" early for long-running outages.
- `aemo-energy-dashboard2/src/aemo_dashboard/pasa/` (Panel) is no longer used by the web app; delete it once the iOS router is reviewed.

## 2026-10-08 (3) — Pump loads out of generation; weekly duid_mapping refresh; SYSTEM.md

**Asked.** Go ahead with excluding pump loads and with a scheduled `duid_mapping` refresh; check the standalone gauge too. Then write a system map, since David is the only user and Claude the maintainer.

**Produced.**
- Pump loads (PUMP1, PUMP2, SNOWYP, SHPUMP, KIDSPHL1/2) set to fuel NULL in `duid_mapping` (log `duid_mapping_history/pump_loads_null_20261008.csv`). Views already drop NULL fuel. Code fixes where NULL would still leak, in `aemo-energy-dashboard2` (commit `b97c85a`): iOS renewable gauge (`api/routers/gauges.py`), iOS evening peak (`api/routers/evening_peak.py`), web evening peak (`evening_peak/evening_analysis.py`). Test `tests/api/test_pump_loads.py`. The 10 other failures in `tests/api` existed before this change (stale fixture DB). Restarted windows 1, 2, 11.
- `PUMPED_HYDRO_DUIDS` corrected in both checkouts (`7c6fd10` in aemo-redesign) to TUMUT3, SHGEN, W/HOE#1, W/HOE#2, KIDSPHG1, KIDSPHG2, plus `PUMP_LOAD_DUIDS`; `~/aemo_production/data/pumped_hydro_duids.txt` rewritten (old copy in `duid_mapping_history/`).
- `aemo-data-updater` commit `e0fed35`: `src/aemo_updater/duid_registry.py`, `scripts/refresh_duid_mapping.py`, 58 tests. Cron Sunday 05:10, log `~/aemo_production/logs/duid_refresh.log`, emails RECIPIENT_EMAIL. Dry run 8 Oct: 0 inserts, 0 fills, 14 conflicts (mostly small water-utility batteries' storage, TB2B1, WDBESS1, SNB01, LIMBESS1; capacity on ADPPV1, CLOVER, SMTHBES1, PIONEER) — left for review.
- `start_services.sh` windows 2 and 3 pointed at `aemo_readonly.duckdb` (they were on `aemo_test.duckdb` at boot, readonly only after the 00:15 restart). Backup `start_services.sh.bak_20261008`.
- `docs/SYSTEM.md`: current-state map (checkouts, services, data flow, tables, mapping maintenance, cron). Protocol now says read it at session start and rewrite it when something changes.

**Decided.** NULL fuel rather than a new label for pump loads: a new label would have leaked into four live totals or series (web gauge total, `_generation_fuel_stats`, 5009 gauge, iOS generation stack); NULL needed three fixes. Pumping is not plotted anywhere — it is load, like battery charging, and hydro is now gross hydro output.

**Corrected — do not undo.** The live renewable gauges never used `PUMPED_HYDRO_DUIDS` (only the retired Panel gauge did), so renewable % was not missing conventional hydro. What was wrong in live numbers was pump consumption counted as `Water` generation: NSW hydro 7 Sep–7 Oct was 471 MW with pumps, 284 MW without. YoY hydro for that window is 1.49 → 1.27 GW, not the 1.84 → 1.46 quoted in chat on 7 Oct.

**Open.** Review the 14 refresh conflicts. Stale `tests/api` fixture DB. Weekly refresh's live write path runs for the first time on Sunday 11 Oct — check the email.

## 2026-10-08 (2) — duid_mapping audit against AEMO sources; battery time-weighting

**Asked.** Fix `duid_mapping` (not touched since the July Gen Info file); check every DUID, not just batteries; find a source fresher than the quarterly Gen Info.

**Sources.** (1) AEMO NEM Registration and Exemption List, sheet "PU and Scheduled Loads" (`https://www.aemo.com.au/-/media/Files/Electricity/NEM/Participant_Information/NEM-Registration-and-Exemption-List.xls`, last-modified 22 Sep 2026): DUID, region, station, participant, fuel, reg/max MW, max storage MWh. (2) Gen Info July 2026 (`~/Downloads` on the Studio): nameplate MW (AC column), storage, commitment status. (3) MMSDM monthly `DUDETAILSUMMARY` (region, dispatch type) and `DUDETAIL` (REGISTEREDCAPACITY, MAXCAPACITY, MAXSTORAGECAPACITY), latest month 2026_08. The existing mapping's MW matches Gen Info nameplate for 91% of rows.

**Produced.** 33 rows corrected, 8 inserted (591 → 599). Edit list with old → new values: `~/aemo_production/data/duid_mapping_history/duid_mapping_edits_20261008.csv`; pre-edit table kept in the DB as `duid_mapping_bak_20261008`. Applied to `aemo_test.duckdb` between collector cycles; readonly picked it up next cycle. Rules: region from MMS (dispatch) > registration > Gen Info; battery MW = registration Max Cap generation; other MW = Gen Info nameplate (AC) > registration Reg Cap; storage = registration > MMS > Gen Info; names and owners from the registration list, trustee clauses stripped.
- Wrong plant behind the DUID (names had been guessed from the code): CGBESS01 Clements Gap SA (was "Castlereagh" NSW), TRGBESS1 Terang VIC (was "Taronga" NSW), LGAPBS1 Lincoln Gap SA (was "Logan" QLD), QPSFB1/2 Quorn Park NSW (was "QLD Solar Farm Battery"; QPSFB1 is solar), PUMP1/2 Wivenhoe pumps QLD (was Tumut 3 NSW), BRDDSF01 Broadsound QLD (was Berida NSW), GUSF1 Gunsynd QLD (was Gunnedah NSW), GESF1 → NSW, WNSF1 Wangaratta, SHOAL1 Shoalhaven Starches gas cogen 54 MW (was hydro 240 MW).
- Blank region / zero MW / zero storage filled: NESBESS1/2, MRNBESS1, STABESS1, SMFBESS1/2, PLBESS1, ORABESS1 (49 → 415 MW, 1,660 MWh), SWANBBF1, BUSF1, LANCSF1, MULWASF1, WANDSF2, CUSF1. ERB01 700 → 460 MW, 1,073 → 1,997 MWh; HPR1 storage 117 → 194; WKIEWA1 34 → 68 MW.
- Inserted (active batteries never mapped): MLB01, SNB02, WILLBES1, BRDDBES1, WOOLES1, ERB02, WOORB1, TB3B1.
- Batteries tab: Util % and $/MWh-cap/yr now divide by storage × hours each DUID was in the window (`n_intervals × 0.5`), so batteries commissioned mid-window are not diluted. Test added. 1Y after both fixes: NSW util 39 / $8,220, QLD 62 / $16,523, VIC 61 / $16,039, SA 56 / $29,148; 69 DUIDs, 27,462 MWh.

**Root cause of the missing rows.** The collector classifies a DUID once, on first sight (`_auto_insert_duid_mapping`), from the DUID string only; low-confidence guesses are skipped and never retried because `known_duids.txt` already holds the DUID. Rows it does insert have blank region, 0 MW, 0 MWh. `duid_exceptions.json` only silences alert emails.

**Not changed (deliberate).** Solar rows where the mapping holds registration Reg Cap rather than Gen Info AC nameplate (10–25% apart: CHILDSF1, CRWARP1, DAYDSF1, GNNDHSF1, HAYMSF1, KARSF1, KERNGSP1, MANNSF2, METZSF1, SRSF1, TB2SF1, WANDSF1, …) — convention, not error. Hydro peaks above registered MW (Tumut 3 1,789 vs 1,500; Poatina, Cethana) are overload capability. TB2B1 storage 84 kept (AEMO lists 41; public sources say ~2 h). 111 mapping rows have no SCADA in 12 months (retired); untouched. UWF1 (auto-classified 6 Oct, wind) is in no source yet.

**Open.**
- Pump loads are in the generation views as `Water`: PUMP1/2, SNOWYP, SHPUMP (and KIDSPHL1/2) report consumption as positive SCADA, and `generation_by_fuel_*` sums them as hydro output — about 166 MW average over 12 months. Needs a decision on how to exclude them (affects all hydro and renewable-share history).
- ERB01 storage is a single current value; it was smaller earlier in the window, so its 1Y cycles are understated.
- Replace the one-shot classifier with a scheduled refresh from the registration list + MMS (proposal in chat 8 Oct).

## 2026-10-08 — Batteries tab: Cap MW fix and column audit

**Asked.** Cap MW totals on the Batteries tab looked wrong (NSW 205 MW against 4,928 MWh); then a correctness audit of every column in that table.

**Produced.** `_battery_agg_node` now returns nameplate `cap_mw` (summed up the tree) instead of `storage_mwh / 24`. Util % keeps the storage/24 denominator, so it reads as cycles per day ×100. 3 tests in `tests/web/test_battery_capacity.py`. Deployed to 5008. 1Y region Cap MW now NSW 2,596, QLD 2,198, VIC 1,665, SA 1,077.

**Audit (1Y window to 8 Oct 2026).** Formulas check out: GWh = Σ max(±scada,0) × 0.5 h; $M = Σ MWh × regional RRP; $/MWh = volume-weighted; spread = disch − charge price; $/MWh-cap/yr = annualised (disch rev − charge cost) / storage MWh; NSW totals reproduce from an independent query. 30-min valuation vs 5-min (scada5 × prices5, last 90 days): net revenue within 1.5%, energy 2–4% low on 30-min. No missing prices. The errors are in `duid_mapping`, not the code:
- 7 battery DUIDs have no region (auto-classified Feb–Jul 2026: NESBESS1/2, MRNBESS1, STABESS1, SMFBESS1/2, PLBESS1), so they are dropped from the tab entirely (~38 GWh discharge).
- Zero storage_mwh on DUIDs that do dispatch: ORABESS1 (also cap 49, peaks 416 MW), CGBESS01, TRGBESS1, LGAPBS1, SWANBBF1, QPSFB1/2. Their GWh and $ count in region totals but not in the storage denominator, inflating region Util % and $/MWh-cap/yr (NSW ~15% of discharge, QLD ~11%).
- ERB01 cap 700 vs observed peak 460 (storage 1,073 = stage 1). QPSFB1 discharges 38 GWh with ~0 charging (behaves like solar); KEPBG1 never charges from grid (DC-coupled) so spread is overstated.
- Util % and $/MWh-cap/yr divide by the full window for DUIDs commissioned inside it (BUNGAMB1, CGBESS01, SWANBBF1, ...).
- Lollipop labels are station names per DUID, so two-DUID stations (Western Downs) appear twice.
- Generators tab (`_pivot_agg_node` ~line 4821) also shows storage/24 as Cap MW for batteries; not changed.

**Open.** Fill region/capacity/storage for the DUIDs above (needs David's go-ahead: `duid_mapping` feeds every tab); decide whether to show Util % as cycles/day.

## 2026-09-29 — Futures data refresh; financial years in the single-contract chart

**Asked.** Bring the futures data up to date; then add financial years to the Futures tab's contract dropdown, with the calculation adjusted.

**Produced.**
- Merged NEM-Review export (21 Jul–29 Sep) into `futures.csv`: 313 → 321 rows. Backup `futures.csv.bak_20260929`; merged file `~/futures_updates/futures_update_2026_09_29.csv`; raw export `nemreview_raw_2026_09_29.csv.raw` (non-`.csv` extension so the updater's newest-file scan skips it).
- Dropdown now has two optgroups, Financial years (slug `FY2027`) then Quarters (slug `2027-1`). Functions `_fy_quarters`, `_fy_contract_average`, `_futures_fy_available`; `_build_single_contract` takes a key `(year, q)` or `("FY", fy)`. 11 tests in `tests/web/test_futures_fy.py`. Deployed to 5008.

**Decided.**
- FY = Australian FY, FY2027 = Jul 2026–Jun 2027 = mean of Q3 2026, Q4 2026, Q1 2027, Q2 2027. Simple mean, not hours-weighted, to match the Cal+1/Cal+2 chart's `_cal_year_average`.
- Shown only once all four quarters have listed (no partial averages as quarters list). A quarter that has finished delivery stops trading about a week after its quarter ends; its last settlement is carried forward so the FY line runs through the year. The FY line ends when its last quarter stops trading.
- Only the weekly 00:00 rows of the export were merged. The export also carried daily 17:00 settlement rows; merging them would have switched the series from weekly to daily partway through.

**Corrected — do not undo.** First version carried expired quarters forward indefinitely, so FY2026 ran on past June 2026 as a flat line. Now clipped at the last quarter's last trade; a test guards it.

**Checked.** FY2027 NSW on 29 Sep 2026 = $86.33, equal to the hand mean of the four quarter columns. FY2024 ends in Jan 2023 because older quarter columns end there in `futures.csv`.

## 2026-09-26 — Compare regions subtab (Generation mix)

**Asked.** A subtab comparing the generation mix across regions, in absolute and share terms, with the usual range selectors. Then: mark each region's renewable share and VRE share on the share chart.

**Produced.** `/generation-mix/regions`, commits `f3ff15c` and `8bc8cab`, deployed to port 5008. Two horizontal stacked-bar charts:
- Energy by region and fuel over the window, GWh or TWh by size. NEM left out (it would dwarf TAS and SA). A label beside each bar gives the total, average GW and net interconnector imports.
- Share by region with NEM (sum of the five regions) on top. Black ticks mark the VRE share (wind + solar + rooftop) and the renewable share (VRE + hydro); both values are listed right of each bar.

Functions: `_regional_mix_energy`, `_regional_net_imports`, `_renewable_shares`, `_generation_regions_content`. 15 tests in `tests/web/test_generation_regions.py`.

**Decided.**
- Energy, not average GW, for the absolute chart (David's call). Always read from the 30-min tables; energy = Σ MW × 0.5 h. Verified `generation_by_fuel_30min` rows are per-interval MW means (equal to the mean of the six 5-min rows) and the table is on a clean 30-min grid in every year from 2020, where it starts.
- Stack order on this subtab is wind, solar, rooftop, hydro, battery, gas, coal, other, on both charts. This puts the VRE and renewable boundaries on segment edges. It differs from the Stack subtab, which keeps coal at the base.
- Battery counts discharge only and is not renewable. Hydro includes pumped-hydro output (the `Water` fuel type doesn't separate it), so RE is slightly high in NSW and QLD; the chart footnote says so.
- Every fuel is clipped at zero per interval before summing (small negative readings exist on "Other" in SA).
- Region pills hidden on this subtab (all regions shown); 1H range hidden.
- Net imports are shown as labels, not bar segments.

**Corrected — do not undo.**
- The new constant is `GENMIX_COMPARE_REGIONS`. The first draft named it `COMPARE_REGIONS`, which already exists at ~line 1837 for Prices › Period Compare and includes NEM; redefining it removed NEM from that subtab. A test guards this.
- Rooftop is filtered to the five parent regionids. `rooftop30` still holds QLDC/QLDN/QLDS/TASN/TASS rows before 2026, which double-count QLD and TAS. A test compares a March 2024 QLD value against a parent-only query.

**12-month values at deploy (to 26 Sep 2026):** VRE / RE share — NEM 39/46, NSW 37/43, QLD 34/36, VIC 39/43, SA 79/79, TAS 24/98. NEM generation including rooftop about 226 TWh.
