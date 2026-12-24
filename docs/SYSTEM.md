# NEM dashboard and collector — system map

How the system runs now. Rewrite the affected section whenever something changes; do not append. History and reasoning live in `SESSIONS.md`; rules that must not break live in tests. Last verified against the machine: 8 Oct 2026.

## Machine and code

Everything runs on daves_mini (.71, `ssh davidleitch@192.168.68.71`), in tmux session `services`.

| Checkout | Remote | What runs from it |
|---|---|---|
| `~/aemo-redesign` (branch `web-dashboard-redesign`) | `davidleitch1/aemo-energy-dashboard2` | `src/aemo_dashboard/web/app.py` only — the live web app file |
| `~/aemo_production/aemo-energy-dashboard2` (branch `main`) | same repo, different branch | every `aemo_dashboard.*` module the web app imports (evening_peak, penetration, generation_comparison, shared/...), the iOS API, the standalone gauge, spot prices |
| `~/aemo_production/aemo-data-updater` | own repo | the collector, alert plugins, gap repair, daily integrity check, duid_mapping refresh |
| `~/aemo_production/outage_monitor` (+ entry `~/aemo_production/run_outage_monitor.py`) | local git only, no remote (since 10 Oct 2026) | PASA / High Impact Outages collector feeding the PASA tab |

**Import trap.** The dashboard2 venv has `aemo_dashboard` installed editable from `aemo-energy-dashboard2/src`, so `app.py` in aemo-redesign imports its helper modules from the *other* checkout. A fix to a shared module goes in `aemo-energy-dashboard2`; a fix to `app.py` goes in `aemo-redesign`. `shared/fuel_categories.py` exists in both and must be kept identical.

Python for everything dashboard-side: `~/aemo_production/aemo-energy-dashboard2/.venv/bin/python`. Collector side: `~/aemo_production/aemo-data-updater/.venv/bin/python`. Env files: `.env` in each of those two checkouts (SMTP, Twilio, `AEMO_DUCKDB_PATH`).

## Services (tmux `services`)

| Win | Name | Port | Runs | DB |
|---|---|---|---|---|
| 0 | collector | — | `python -m aemo_updater.collectors.unified_collector_duckdb` in aemo-data-updater | writes `aemo_test.duckdb` |
| 1 (log only) | itk-dashboard | 5008 | launchd job `com.itk.nem-dashboard`: `uvicorn app:app --workers 4` from `aemo-redesign/src/aemo_dashboard/web` | readonly (hard-coded `DB_PATH` in app.py) |
| 2 | renewable-gauge | 5009 | `renewable_gauge_stacked.py` in dashboard2 | readonly |
| 3 | spot-prices | 8081 | Panel app in dashboard2 | readonly |
| 4 | iea-global | 5202 | `iea_dashboard/run.sh` | own data |
| 5 | isso-comments | 8080 | Isso | — |
| 7 | outage-monitor | — | `run_outage_monitor.py` | — |
| 9 | battery-monitor | — | `battery_monitor.py` (records, low-SOC alerts) | readonly |
| 10 | cloudflared | — | tunnel for all public hostnames | — |
| 11 | nemgenapi | 8002 (localhost) | iOS app API, `PYTHONPATH=src uvicorn aemo_dashboard.api.main:app` in dashboard2 | readonly (default in `api/db.py`) |
| 12 | demand-forecast | 5201 | aemo-demand-forecast | — |
| 13 | nembids | 8095 | `~/nem_bids_app` | `bids_readonly.duckdb` + readonly |
| 14 | intl-energy | 8098 | `~/intl_energy` | own data |

Windows 6 (status text) and 8 (karen gallery) are not NEM services.

**The NEM dashboard runs under launchd at normal priority (since 24 Dec 2026).** Everything started from the cron-launched tmux session runs at macOS background priority, about 3x slower. `~/tmux_files/start_dashboard.sh` starts or restarts it; `start_services.sh` and `restart_dashboards.sh` both call that script. The job file is `~/tmux_files/com.itk.nem-dashboard.plist`, loaded into the user domain, so no GUI login or password is needed. launchd restarts it after a crash. If launchd refuses, the script starts it in tmux window 1 as before and logs a WARNING in `restart_log.txt`. Window 1 tails `~/aemo_production/logs/itk-dashboard.log`. To stop it: `launchctl bootout user/501/com.itk.nem-dashboard`; Ctrl-C in window 1 only stops the log tail. The other services still run at background priority.

**Environments (24 Dec 2026).** Windows 1–4 and 11 use `aemo-energy-dashboard2/.venv313` (Python 3.13.18 native, DuckDB 2.0.1, pandas 2.3.3; pins in `requirements-venv313.txt`). Windows 0, 7 and 9 and the cron scripts use `aemo-data-updater/.venv` (DuckDB 1.4.4). Windows 12, 13 and 14 each have their own `.venv`, pinned in `requirements.txt`. The monitor runs on `~/anaconda3` (DuckDB 1.3.2). `uv` on .71 picks the Intel Homebrew Python unless told `cpython-3.13-macos-aarch64-none`.

**The other services' launch lines live in two scripts and must match:** `~/tmux_files/start_services.sh` (boot, via `@reboot` cron) and `~/tmux_files/restart_dashboards.sh` (nightly 00:15; restarts windows 1–4 only). Process signatures for the half-hourly health check are in `~/tmux_files/monitor_services.py`. No uvicorn runs with `--reload`: a code change needs `C-c` in the window and the launch line re-sent.

**Deploying a web change:** run tests (`python -m pytest tests/web -q` in aemo-redesign), start a second uvicorn from the same directory on port 5099, check it, kill it, run `~/tmux_files/start_dashboard.sh` (about 5 s of downtime). For a dashboard2 module change, do that *and* restart window 11 (and 2/3 if they use it).

## Data flow

AEMO NEMweb → collector (every 4.5 min) → `~/aemo_production/data/aemo_test.duckdb` → at the end of each cycle the collector refreshes `aemo_readonly.duckdb` by APFS clone + atomic rename (`aemo_updater/replica.py`, since 25 Nov 2026; falls back to a byte copy and logs `(copy)` if cloning fails). A clone shares disk blocks with the primary, so a replica costs almost no space and Time Machine's hourly local snapshots pin only the ~10 MB a cycle changes, where full copies pinned about 190 GB → every app reads the readonly copy.

- **Never write to `aemo_readonly.duckdb`.** The next cycle overwrites it. Edits (including `duid_mapping` and view definitions, which live in the DB) go into `aemo_test.duckdb`, between cycles: the collector holds an exclusive lock during a cycle, so writers retry `duckdb.connect` on `IOException`.
- No app may open `aemo_test.duckdb`; it contends with the collector's lock.
- `tests/test_readonly_replica.py` in aemo-data-updater uses temporary paths only (since 24 Dec 2026). The earlier version used the production paths and, run without the `.env`, cloned the empty `aemo.duckdb` over `aemo_readonly.duckdb` on 12 Dec 2026; any new test that builds a `DuckDBCollector` must pass every DB path in `config`.
- Bids go to a separate `bids.duckdb` with its own `bids_readonly.duckdb` copy.
- Network constraints go to a separate `constraints.duckdb` with its own `constraints_readonly.duckdb` copy (live from 24 Nov 2026; history from 1 Jul 2024). The collector's last step each cycle parses `DISPATCH,CONSTRAINT` and `DISPATCH,LOCAL_PRICE` from the DispatchIS files already in its cache. Tables: `constraint_binding5` (binding rows only), `constraint_intervals` (one row per interval processed; the integrity ledger), `local_price5` (AEMO's per-unit local price adjustment), definitions `gencondata`, `spd_connection_point`, `spd_interconnector`, `spd_region`, `genconset`, `genconsetinvoke` (monthly MMSDM archive only, so 4–6 weeks behind), `network_outagedetail`, `network_outageconstraintset`, `dudetailsummary`; views `unit_binding`, `local_price_computed`. Schema: `aemo-data-updater/src/aemo_updater/constraints_store.py`. Jobs: `constraints_repair.py` (04:45 daily; enumerates the ledger, refills from CURRENT then ARCHIVE, emails only if holes older than 3 h remain), network outages applied by the collector itself each cycle (newest `PUBLIC_NETWORK` file, `aemo_updater/network_outages.py`, state `network_outages_last.txt`; since 3 Dec 2026, replacing the :07/:37 cron job `refresh_network_outages.py`, which is now for manual runs only), `backfill_constraints.py --auto` (05:30 on the 3rd/10th/17th/24th; new definitions and a reconcile of the newest archive month — `inserted N` above zero in `logs/constraints_monthly.log` means live collection missed rows). More history: `backfill_constraints.py --start <earlier month> --end 2024-06` without `--snapshots`. Plan: `snakeplay/AEMO_spot/plans/congestion_data_plan.md`.
- `network_summary.duckdb` is a derived file for the Network tab: daily summaries by congestion area, cause and unit, rebuilt whole every 15 minutes (cron, about 6 s, tmp then atomic rename) by `aemo-data-updater/scripts/build_network_summary.py` from `constraints_readonly.duckdb` and `aemo_readonly.duckdb`. Open it per query; never hold a connection. Rules (area grouping, definition fallback, curtailment valuation) are in `src/aemo_updater/network_summary.py`; names of the largest areas in `config/network_area_names.csv`.
- The Network tab (`web/network.py`; routes `/network`, `/network/map`, `/network/causes`, `/network/units`, `/network/now`, `/network/area`, `/network/unit`) reads `network_summary.duckdb` for everything except Now (which reads `constraints_readonly.duckdb`) and the map's geometry (`web/network_geo.json`: unit coordinates, the lines attached to each congestion area, the 220 kV+ network; Geoscience Australia CC BY 4.0, NEMPulse, OpenStreetMap; rebuilt on the Studio and copied in by hand). The map's basemap tiles are fetched by the viewer's browser from CARTO. The area page's Equation view reads `constraint_equation`, `constraint_equation_meta`, `constraint_hour` and `area_note` from the summary; rankings come from `area_rank`. The builder keeps area ids stable through `~/aemo_production/data/network_area_registry.json` (do not delete; a `.bak` sits beside it) and reads hand notes from `aemo-data-updater/config/network_area_notes.json`. `network.py` honours `NETWORK_SUMMARY_DB` for a test server. `scripts/network_change_report.py` (cron 07:15 on the 11th) emails what needs upkeep.

## Tables that matter and where their truth comes from

| Table | Grain | Notes |
|---|---|---|
| `scada5`, `scada30` | per DUID | Generation MW. Battery BDUs are signed (charge negative). **Pump loads report consumption as positive MW.** |
| `prices5`, `prices30` | per region | `prices30` holds raw 5-min rows Oct-2021 → ~Jun-2024; resample before any frequency statistic in that window. |
| `demand30` | per region | `demand` = AEMO `OPERATIONAL_DEMAND` (excludes grid battery charging and pump load; includes battery discharge as supply). `demand_less_snsg` alongside. |
| `rooftop30` | per region | Holds sub-regions QLDC/QLDN/QLDS/TASN/TASS before 2026: always filter to the five parent regions. |
| `bdu5` | per region | Battery charge/discharge and stored energy. |
| `duid_mapping` | per DUID | region, site name, owner, capacity_mw, storage_mwh, fuel. **Exists only in the DB** — no file behind it. |
| `battery_capacity`, `battery_capacity_monthly` | per battery DUID (current; and per month) | Measured usable MW and MWh, status (operating / low_use / commissioning), operating_from, flags. Built nightly by `scripts/build_battery_capacity.py` from `battery_unit5` (bids DB) and `scada5`. |
| `battery_unit5` (in `bids.duckdb`) | 5-min per battery DUID | totalcleared, availability, initial_energy_storage, energy_storage, min_availability from Next_Day_Dispatch UNIT_SOLUTION; collector writes it with `bid_dispatch` once a day; backfilled from 1 Nov 2025. |

Generation views (`generation_by_fuel_5min/30min`, `duid_info`, ...) are joins of scada × `duid_mapping` and drop rows whose fuel is NULL.

**`duid_mapping` maintenance.**
- New DUIDs: the collector inserts a guessed row on first sight (fuel from the DUID string, blank region, 0 MW) and never retries a low-confidence guess.
- Weekly fix-up: `scripts/refresh_duid_mapping.py` (cron Sunday 05:10) pulls the AEMO Registration and Exemption List and MMSDM `DUDETAIL`/`DUDETAILSUMMARY`, inserts active unmapped DUIDs, fills blank fields, and emails conflicts without overwriting them. History and edit logs: `~/aemo_production/data/duid_mapping_history/`. Pre-audit copy of the table: `duid_mapping_bak_20261008`.
- **Loss factors:** the same job writes `~/aemo_production/data/loss_factors.parquet` (per DUID and date range: `tlf_gen`, `tlf_load`, `dlf`) from `DUDETAILSUMMARY`. A failed or shrunken download keeps the old file and is noted in the Sunday email. Read by `web/station_page.py`. New factors start each 1 July; AEMO's monthly file for July appears in early August, and until then the previous year's factor stays in use.
- Conventions: non-battery MW = Gen Info AC nameplate (else registered capacity); battery MW = registered max capacity; storage = registered max storage; region from MMS (the registration list has errors).
- **Battery capacity is usable, not registered (since 12 Dec 2026).** For fuel 'Battery Storage', `capacity_mw` and `storage_mwh` hold measured usable values; AEMO's registered figures are in `capacity_mw_registered` / `storage_mwh_registered`. `scripts/build_battery_capacity.py` (cron 06:20 daily, emails if its gate is red and every Sunday) measures each unit per month: usable MW = 90th percentile of daily maximum offered MW (AVAILABILITY); usable MWh = the larger of the 3-month rolling stored-energy range (P99.5 − P0.5 of INITIAL_ENERGY_STORAGE) and the longest single metered discharge. Stored energy falls one-for-one with metered discharge (median 1.04), so no efficiency factor is applied; a unit whose ratio is outside 0.85–1.20 falls back to registered MWh (`registered_fallback`). Commissioning units (no 14-day window with 10 operating days) keep registered values and their months carry NULL usable values. `duid_mapping` is updated only when the five-check gate is green, after a CSV snapshot to `duid_mapping_history/battery_capacity_snapshot_<date>.csv`. The weekly refresh compares batteries with AEMO through the registered columns, so measured values are not reported as conflicts. Acceptance tests against the live replicas: `tests/test_battery_capacity_live.py`. Units AEMO publishes no stored energy for (KEPBG1, MVSES1) are not measured and keep their mapping values.
- **Pump loads** (PUMP1, PUMP2 = Wivenhoe; SNOWYP = Tumut 3; SHPUMP = Shoalhaven; KIDSPHL1/2 = Kidston) carry fuel NULL so they are not counted as hydro. Queries that join `duid_mapping` directly must keep `fuel IS NOT NULL`. `fuel_categories.PUMPED_HYDRO_DUIDS` lists the six pumped-storage *generators*; no live code applies it.
- `~/aemo_production/data/duid_exceptions.json` only silences new-DUID alert emails.

Other hand-maintained data: `~/aemo_production/data/futures.csv` (merge NEM-Review exports with `update_futures.py`; the launchd job `com.aemo.update-futures` is dead).

## Scheduled jobs (crontab on .71)

| When | Job |
|---|---|
| @reboot | `start_services.sh` |
| 00:15 daily | `restart_dashboards.sh` (windows 1–4) |
| :30 hourly | `monitor_services.py` (service health) |
| every 30 min | `itk-infrastructure/clients/ops/run_job.sh health` |
| 11:00 daily | STTM gas prices |
| 12:00 / 19:00 or 19:30 | midday / evening reports; `itk_mail send_daily.py` sends them 5 min later |
| 04:17 daily | `weekly_integrity.py` (despite the name: daily survey + repair of all 12 base tables; Sunday emails the full report and retries the known-unreachable ledger, other days email only if something was missing; see "Data integrity") |
| :02/:17/:32/:47 | `catchup_repair.py` (runs `weekly_integrity.py --email-policy always` when the collector has caught up but left two or more holes; see "Data integrity") |
| Sun 03:00 | IEA dashboard backup |
| Sun 05:10 | `refresh_duid_mapping.py` (email) |
| Mon 06:40, 09:30, 18:00 | intl_energy collection |

**Data integrity (`aemo-data-updater/scripts/weekly_integrity.py`, `gap_repair.py`; tests `tests/test_integrity_all_tables.py`).** Surveys every collector-written base table from its own first row to `now - lag` by absolute enumeration of expected intervals (never LAG between rows, never bounded by MAX): prices5, scada5, transmission5, bdu5, curtailment_regional5 (lag 20 min); curtailment5 and curtailment_duid5 (lag 30 h, they come from Next_Day_Dispatch, published about 04:30 the next day); prices30, scada30, transmission30 (45 min); demand30 (90 min); rooftop30 (120 min); plus `demand30.demand_less_snsg` NULLs (from 30-Jan-2025, older than 3 h). "Now" is NEM time (UTC+10), not the host clock, which follows Sydney daylight saving. Tables on the five-region pattern also count a timestamp as a gap when a main region is absent.
Repair sources: DispatchIS (prices5, transmission5, bdu5, curtailment_regional5) and Dispatch_SCADA (scada5) from CURRENT, then daily ARCHIVE zips (about 12 months), then MMSDM for prices5/scada5 only; demand30 from Operational_Demand CURRENT (about 60 days) then weekly ARCHIVE zips; rooftop30 from ROOFTOP_PV MEASUREMENT CURRENT (about 14 days) then weekly ARCHIVE zips (from Sep-2025; the file stamped T+30 min holds interval T); demand_less_snsg from Operational_Demand_Less_SNSG CURRENT (every file since 30-Jan-2025); curtailment5 and curtailment_duid5 from the Next_Day_Dispatch daily zip in CURRENT (back to Sep-2025; the monthly ARCHIVE zips are 230 MB and not used). prices30/scada30/transmission30 are never downloaded: labels are rebuilt from the 5-minute table with the end-labelled bucket (label-30 min, label], only where all six intervals exist.
Writes are anti-join inserts on each table's key, so an existing row is never deleted or changed; the one UPDATE fills a NULL `demand_less_snsg`. Derived rows are replaced only for a (label, key) that received a newly inserted 5-minute row.
Locking: the script does not stop the collector. It waits for the gap between collector cycles (the collector closes its connection for the 4.5 min sleep and retries a lock conflict for about 30 s), checks the replica copy is not mid-flight, takes the primary, inserts, re-surveys the primary under the same lock and releases. `--stop-collector` keeps the older Ctrl-C-via-tmux route, with a precise process match and a 600 s wait, and never types the start command into a collector that failed to stop.
Known-unreachable ledger: `~/aemo_production/logs/integrity_known_gaps.json` holds gaps older than 4 days that survived a repair (172 rooftop30 intervals from Aug-2024 to Aug-2025, before nemweb ARCHIVE starts, plus single scada30/transmission30/demand30 labels from 2024). Daily runs exclude them; Sunday runs retry them. Gaps under 4 days old sit in the CURRENT/ARCHIVE seam and are retried next run.

Catch-up repair (`scripts/catchup_repair.py`, tests `tests/test_catchup_repair.py`, cron every 15 min, added 13-Nov-2026): after downtime longer than one 12-file batch the collector fetches the newest files first and leaves a hole behind them. The script opens only `aemo_readonly.duckdb`, read-only, and does nothing while the newest prices5 row is more than 20 min old (collector still catching up, or an AEMO stall). Once current, it lists missing labels over the last 12 h in prices5, scada5, transmission5, bdu5, prices30, scada30 and transmission30, ignoring the newest label of each step. Two or more holes not tried before run `weekly_integrity.py --email-policy always` (which takes the lock between cycles and emails the summary). Each hole is tried once; tried holes are kept for 24 h in `~/aemo_production/logs/catchup_repair_state.json`. A single missing label is left to the 04:17 run, and the script is quiet 04:00–05:00 host time. Log: `~/aemo_production/logs/catchup_repair.log` (empty unless it acted). The collector code is not changed by it.

**PASA data (outage monitor, tmux window 7).** Separate from the DuckDB pipeline; writes parquet in `~/aemo_production/data/`:
- `outages_stpasa.parquet` — latest ST-PASA run per (DUID, half-hour), about 7 days of runs kept.
- `outages_pdpasa.parquet` — PD-PASA DUID availability, latest run only, refreshed every 30 min; supplies the "now" interval (ST-PASA starts at the next trading day).
- `outages_mtpasa.parquet` — latest MT-PASA publish per (DUID, DAY), days from today on. AEMO publishes about 4 times a day; a publish starts about 2 days after its publish date.
- `outages_mtpasa_history.parquet` — MT-PASA revision history, change-compressed: one row per (DUID, DAY) only when availability or unit state changes. Rebuild a view at any publish with `outage_monitor/mtpasa_history.py:mtpasa_asof`. Backfilled from the last publish of each day since 1 Oct 2025 (`outage_monitor/scripts/backfill_mtpasa_history.py`; NEMweb Current keeps every MT-PASA file since Aug 2020).
- `outages_high_impact.parquet` — AEMO High Impact Outages (transmission), weekly.

The Mac Studio watchdog checks .71 every 30 min and SMSes on failure (see memory note on the watchdog).

## Dashboard definitions worth knowing

- Batteries fleet (`/batteries`): when `battery_capacity_monthly` exists, only 30-min rows in months a unit was operating (or before 1 Nov 2025, or for units never measured) count; storage-hours use each month's usable MWh. Units with nothing counted drop out and the subtitle reports them as commissioning units not counted. The station trend's cycles use the monthly usable MWh. `AEMO_DASH_DB_PATH` overrides the app's DB path (test servers only).

- Battery tab: Cap MW = nameplate (registered max) MW. Util % = discharge ÷ (storage × days in window) — 100% means one full cycle a day. Util % and $/MWh-cap/yr weight each DUID by the hours it reported in the window.
- **Generators tab (`/generators`):** the server sends one flat row per DUID for the date range; `web/generators_pivot.js` filters, groups and totals in the browser. Only range changes make a request. Region and fuel are include lists: empty means All. Groups whose fuel or region is picked, or that are the only row at their level, start open, so Coal + NSW lists the stations. On this tab a group or station name opens the next level and "charts" leads to Station Analysis; on Batteries a name still leads to Station Analysis. The shared table builder skips a rebuild when its data has not changed, because `htmx:afterSettle` also fires for the header clock every 30 s.
- **Half-hour prices:** read them through `web/half_hour_prices.py` (`PRICES_HALF_HOUR`, `price_source()`), never from `prices30`/`prices_30min` directly; `tests/web/test_half_hour_prices.py` fails otherwise. It averages the raw 5-minute rows of 1 Oct 2021 to 1 Jul 2024 04:30. Generation mix › Yr on yr reads `prices30` from the other checkout (`api/routers/generation_comparison.py`, shared with the iPhone API); it only compares the last 12 months with the 12 before, so it does not reach that window.
- Battery figures count discharge only as "generation"; battery and transmission are excluded from renewable-share denominators.
- NEM prices are demand-weighted across regions.
- **Coal outages (`/pasa/coal`, `web/coal_outages.py`):** MW offline = `duid_mapping.capacity_mw` − `bid_volume5.pasaavailability`, mean over the trading day. Cause = the state in the last MT-PASA publish before the day began (04:00): `*UNPLAN*` unplanned, other `*PLAN*` planned, anything else "not in plan". While at least half the unit is out, days not in the plan take the next labelled cause, else the last. Before 14 Oct 2023 there is no state: not in the plan → "not in plan"; shown in the plan 28 days before the day and 14 days before the outage began → planned (whole outage if that holds in its first 8 days, else those days); otherwise unplanned. Computed on request and held for 30 minutes per worker (about 2 s to build). Plans: `coal_mtpasa_history_2020_2025.parquet` (fixed file) then `outages_mtpasa_history.parquet`. A new coal DUID, or a changed `capacity_mw`, changes the history shown.
- PASA tab (`web/pasa_data.py`, `web/pasa_transmission.py`): scheduled fuels only (Coal, CCGT, OCGT, Gas other, Water). MW out = `duid_mapping.capacity_mw` − ST-PASA *PASA availability* (not MAXAVAIL, which counts recallable economic shutdowns); a unit is out at ≥ 50 MW. MT-PASA outage days = unit state OUTAGE*/DERATING* with ≥ 50 MW out; Planned/Unplanned from that state; MOTHBALLED and RETIRED are footnoted, not counted. Return-date changes compare the latest publish with the last publish of each of the previous 25 weeks; "before" dates mark outages already present at the start of the window (slip is then a lower bound); open-ended = runs to within 7 days of the MT-PASA horizon.
