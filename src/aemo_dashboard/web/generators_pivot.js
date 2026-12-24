// Generators tab: filter, group and total in the browser.
//
// The server sends one flat row per DUID for the chosen date range. Fuel,
// region, grouping and column changes are handled here without a request; only
// the range pills go back to the server. The pure functions at the top are
// tested from Python through node (tests/web/test_generators.py).
(function (root) {
  "use strict";

  // ── Pure functions ────────────────────────────────────────────────────────

  // Filters are "include" lists; an empty list means All. Choosing every
  // option is the same as All.
  function toggleFilter(selected, value, options) {
    if (!value) return [];
    var next = options.filter(function (o) {
      var on = selected.indexOf(o) >= 0;
      return o === value ? !on : on;
    });
    return next.length === options.length ? [] : next;
  }

  // Columns are plain on/off, and the last one cannot be switched off.
  function toggleColumn(selected, value, options) {
    var next = options.filter(function (o) {
      var on = selected.indexOf(o) >= 0;
      return o === value ? !on : on;
    });
    return next.length ? next : selected;
  }

  // Put `value` in a group slot, then drop blanks and repeats.
  function setGroup(groups, slot, value) {
    var slots = [groups[0] || "", groups[1] || "", groups[2] || ""];
    slots[slot] = value;
    var next = slots.filter(function (d, i) {
      return d && slots.indexOf(d) === i;
    });
    return next.length ? next : ["fuel"];
  }

  function filterUnits(units, state) {
    return units.filter(function (u) {
      return (!state.region.length || state.region.indexOf(u.region) >= 0)
          && (!state.fuel.length || state.fuel.indexOf(u.fuel) >= 0);
    });
  }

  // Price and utilisation come from the pooled sums, never from averages of
  // the rows underneath.
  function totals(rows, hours) {
    var mwh = 0, rev = 0, cap = 0;
    rows.forEach(function (r) { mwh += r.mwh; rev += r.rev; cap += r.cap; });
    return {
      gen_gwh: mwh / 1e3,
      rev_m: rev / 1e6,
      price: mwh > 0 ? rev / mwh : null,
      util: cap * hours > 0 ? mwh / (cap * hours) * 100 : null,
      cap_mw: cap,
      n_items: rows.length,
    };
  }

  // Groups → station → DUID, each level sorted by generation.
  // `_auto` marks group rows that start open: those whose fuel or region was
  // picked, and any that is the only row at its level. So Coal + NSW shows the
  // NSW coal stations straight away.
  function buildTree(units, groups, hours, picked) {
    var levels = groups.concat(["station", "duid"]);
    function level(rows, depth, ctx, path) {
      var dim = levels[depth], buckets = new Map();
      rows.forEach(function (r) {
        if (!buckets.has(r[dim])) buckets.set(r[dim], []);
        buckets.get(r[dim]).push(r);
      });
      var nodes = [];
      buckets.forEach(function (sub, key) {
        var c = Object.assign({}, ctx);
        c[dim] = key;
        var node = totals(sub, hours);
        node.label = key;
        node.kind = depth < groups.length ? "group" : dim;
        node.ctx = c;
        node._path = path + "\u0001" + key;
        node._auto = node.kind === "group" && (buckets.size === 1
          || !!(picked && picked[dim] && picked[dim].indexOf(key) >= 0));
        if (dim !== "duid") node._children = level(sub, depth + 1, c, node._path);
        nodes.push(node);
      });
      return nodes.sort(function (a, b) { return b.gen_gwh - a.gen_gwh; });
    }
    return level(units, 0, {}, "");
  }

  // Every group slot is written out: a missing g2 means the default, not none.
  function urlParams(state) {
    var p = {
      g1: state.groups[0] || "", g2: state.groups[1] || "",
      g3: state.groups[2] || "", cols: state.cols.join(","),
      range: state.range,
    };
    if (state.region.length) p.region = state.region.join(",");
    if (state.fuel.length) p.fuel = state.fuel.join(",");
    if (state.start) p.start = state.start;
    if (state.end) p.end = state.end;
    return p;
  }

  var api = {
    toggleFilter: toggleFilter, toggleColumn: toggleColumn,
    setGroup: setGroup, filterUnits: filterUnits, buildTree: buildTree,
    urlParams: urlParams,
  };
  if (typeof module !== "undefined" && module.exports) {
    module.exports = api;
    return;
  }

  // ── Page wiring ───────────────────────────────────────────────────────────

  var page = null;      // {units, hours, rangeText, options, state}
  var pending = null;   // range asked for by a request still in flight

  function onPage() { return document.getElementById("gen-range"); }

  // Rows the user opened, and rows that opened by themselves and were closed.
  function rememberExpanded() {
    if (!root._pivotTable || !onPage()) return;
    var open = new Set(), closed = new Set();
    (function walk(rows) {
      rows.forEach(function (row) {
        var d = row.getData();
        if (!d._children) return;
        if (!row.isTreeExpanded()) { if (d._auto) closed.add(d._path); return; }
        if (!d._auto) open.add(d._path);
        walk(row.getTreeChildren());
      });
    })(root._pivotTable.getRows());
    root._pivotOpened = open;
    root._pivotClosed = closed;
  }

  function startsOpen(d) {
    if (root._pivotOpened && root._pivotOpened.has(d._path)) return true;
    return !!d._auto && !(root._pivotClosed && root._pivotClosed.has(d._path));
  }

  function paintPills() {
    var s = page.state;
    document.querySelectorAll("[data-gen]").forEach(function (b) {
      var kind = b.dataset.gen, val = b.dataset.val, on, off = false;
      if (kind === "group") {
        var slot = Number(b.dataset.slot);
        on = (s.groups[slot] || "") === val;
        off = !!val && !on && s.groups.slice(0, slot).indexOf(val) >= 0;
      } else {
        on = val ? s[kind].indexOf(val) >= 0 : !s[kind].length;
      }
      b.classList.toggle("active", on);
      b.classList.toggle("disabled", off);
      b.disabled = off;
      b.setAttribute("aria-pressed", String(on));
    });
  }

  function refreshData() {
    var units = filterUnits(page.units, page.state);
    var stations = new Set(units.map(function (u) { return u.station; }));
    root._pivotData = buildTree(units, page.state.groups, page.hours, page.state);
    root._pivotCols = page.state.cols;
    document.getElementById("gen-subtitle").textContent =
      page.state.groups.map(function (g) { return page.options.group[g]; })
        .concat(["Station", "DUID"]).join(" → ")
      + " · " + stations.size.toLocaleString("en-AU") + " stations / "
      + units.length.toLocaleString("en-AU") + " DUIDs · " + page.rangeText;
  }

  function syncUrl() {
    history.replaceState(history.state, "", "/generators?"
      + new URLSearchParams(urlParams(page.state)).toString());
  }

  // Called by the inline script in the /generators body.
  function mount(next) {
    // Pills clicked while a new range was loading are kept.
    if (page && pending !== null && pending === next.state.range) {
      ["groups", "cols", "region", "fuel"].forEach(function (k) {
        next.state[k] = page.state[k];
      });
    } else {
      root._pivotOpened = root._pivotClosed = null;
    }
    pending = null;
    page = next;
    root._pivotRange = page.state.range;
    root._pivotStart = page.state.start;
    root._pivotEnd = page.state.end;
    root._pivotSort = null;
    paintPills();
    refreshData();
    if (root._buildPivotTable) requestAnimationFrame(root._buildPivotTable);
  }

  document.addEventListener("click", function (e) {
    var b = e.target.closest ? e.target.closest("[data-gen]") : null;
    if (!b || !page) return;
    var s = page.state, kind = b.dataset.gen, val = b.dataset.val;
    rememberExpanded();
    if (kind === "group") {
      s.groups = setGroup(s.groups, Number(b.dataset.slot), val);
    } else if (kind === "cols") {
      s.cols = toggleColumn(s.cols, val, page.options.cols);
    } else {
      s[kind] = toggleFilter(s[kind], val, page.options[kind]);
    }
    paintPills();
    refreshData();
    syncUrl();
    if (kind !== "cols" && root._pivotTable) {
      root._pivotTable.setData(root._pivotData);
      root._pivotBuiltFor = root._pivotData;
    } else if (root._buildPivotTable) {
      root._pivotSort = root._pivotTable
        ? root._pivotTable.getSorters().map(function (x) {
            return {column: x.field, dir: x.dir};
          }) : null;
      root._buildPivotTable();
    }
  });

  // Range pills and the custom-date form carry the current selection.
  document.addEventListener("htmx:configRequest", function (e) {
    if (!page || !e.target.closest || !e.target.closest("#gen-range")) return;
    rememberExpanded();
    var p = urlParams(page.state);
    ["g1", "g2", "g3", "cols", "region", "fuel"].forEach(function (k) {
      if (p[k] !== undefined) e.detail.parameters[k] = p[k];
    });
    pending = new URLSearchParams(e.detail.path.split("?")[1] || "").get("range")
      || e.detail.parameters.range;
  });

  document.addEventListener("htmx:afterSettle", function () {
    if (!onPage()) { page = null; pending = null; }
    else if (page && location.pathname === "/generators") syncUrl();
  });

  api.mount = mount;
  api.startsOpen = startsOpen;
  root.GenPivot = api;
})(typeof window !== "undefined" ? window : globalThis);
