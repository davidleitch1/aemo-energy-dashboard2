/* "Download" under every table: a transparent PNG of the table for articles.

   The picture is drawn on a canvas from the table as laid out on screen: text
   where the browser put it, rules, coloured cells and small bars. Page
   backgrounds (cream, grey stripes) are left out so it sits on a white page.
   The Tabulator tables only keep visible rows in the page, so for those a plain
   table is built off-screen from every open row and drawn instead.

   Opt a table out with class "itk-no-download" on it or on a parent. */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else { root.ItkTable = api; api.wire(); }
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var INK = "#100f0f", MUTED = "#6f6e69", RULE = "#e6e4d9";
  var EXTRA = 26, MAX_W = 2400, MAX_H = 16000;

  /* ---- rules that need no page (tested in node) ---- */
  function rgba(c) {
    var m = /^rgba?\(([^)]+)\)/.exec(c || "");
    if (!m) return null;
    var p = m[1].split(/[\s,\/]+/).filter(Boolean).map(Number);
    return { r: p[0], g: p[1], b: p[2], a: p.length > 3 ? p[3] : 1 };
  }
  // Page and stripe colours: light and close to grey.
  function isPaper(c) {
    var v = rgba(c);
    if (!v || v.a === 0) return true;
    var hi = Math.max(v.r, v.g, v.b), lo = Math.min(v.r, v.g, v.b);
    return lo >= 212 && hi - lo <= 24;
  }
  function scaleFor(w, h) {
    return Math.max(0.5, Math.min(3, Math.max(1, MAX_W / w), MAX_H / h));
  }
  function slug(s) {
    return String(s || "").toLowerCase().replace(/[^a-z0-9]+/g, "_")
      .replace(/^_+|_+$/g, "").slice(0, 60).replace(/_+$/, "");
  }
  function fileName(heading, path, d) {
    var p = function (n) { return (n < 10 ? "0" : "") + n; };
    return "itk_" + (slug(heading) || slug(path) || "table") + "_table_" + d.getFullYear()
      + p(d.getMonth() + 1) + p(d.getDate()) + "_" + p(d.getHours()) + p(d.getMinutes()) + ".png";
  }
  function byline(path) {
    return "Data: " + (path.indexOf("/futures") === 0 ? "ASX" : "AEMO")
      + "   ·   Visualisation: ITK";
  }

  /* ---- drawing ---- */
  function shown(el) {
    var s = getComputedStyle(el);
    return s.display !== "none" && s.visibility !== "hidden" && +s.opacity !== 0;
  }
  // One piece per line of a text node: {text, left, right, top, bottom}.
  function lines(node) {
    var t = node.nodeValue, out = [], range = document.createRange(), re = /\S+/g, m;
    function add(a, b) {
      range.setStart(node, a); range.setEnd(node, b);
      var rs = range.getClientRects();
      if (rs.length > 1 && b - a > 1) { for (var i = a; i < b; i++) add(i, i + 1); return; }
      var r = rs[0];
      if (!r || !r.width) return;
      var last = out[out.length - 1];
      if (last && Math.abs(last.top - r.top) < 2 && r.left >= last.left) {
        last.text += t.slice(last.end, b).replace(/\s+/g, " ");
        last.right = r.right; last.end = b;
      } else out.push({ text: t.slice(a, b), left: r.left, right: r.right,
                        top: r.top, bottom: r.bottom, end: b });
    }
    while ((m = re.exec(t))) add(m.index, m.index + m[0].length);
    return out;
  }
  function paintBox(ctx, el, ox, oy) {
    var s = getComputedStyle(el), r = el.getBoundingClientRect();
    if (!r.width || !r.height) return;
    var x = r.left - ox, y = r.top - oy;
    if (!isPaper(s.backgroundColor)) {
      ctx.fillStyle = s.backgroundColor;
      ctx.fillRect(x, y, r.width, r.height);
    }
    [["Top", x, y, r.width, 0], ["Bottom", x, y + r.height, r.width, 1],
     ["Left", x, y, 0, 0], ["Right", x + r.width, y, 0, 1]].forEach(function (b) {
      var w = parseFloat(s["border" + b[0] + "Width"]) || 0, c = rgba(s["border" + b[0] + "Color"]);
      if (!w || s["border" + b[0] + "Style"] === "none" || !c || !c.a) return;
      ctx.fillStyle = s["border" + b[0] + "Color"];
      if (b[3]) ctx.fillRect(b[1], b[2] - (b[4] ? w : 0), r.width, w);
      else ctx.fillRect(b[1] - (b[4] ? w : 0), b[2], w, r.height);
    });
  }
  function paintText(ctx, node, ox, oy) {
    var el = node.parentElement, s = getComputedStyle(el);
    ctx.font = [s.fontStyle, s.fontWeight, s.fontSize, s.fontFamily].join(" ");
    if ("letterSpacing" in ctx) ctx.letterSpacing = s.letterSpacing === "normal" ? "0px" : s.letterSpacing;
    ctx.fillStyle = el.closest("a") ? INK : s.color;      // a link is plain text in a picture
    ctx.textBaseline = "alphabetic";
    lines(node).forEach(function (l) {
      var t = s.textTransform === "uppercase" ? l.text.toUpperCase() : l.text;
      var m = ctx.measureText(t), up = m.fontBoundingBoxAscent, down = m.fontBoundingBoxDescent;
      var y = l.top + (l.bottom - l.top - up - down) / 2 + up - oy;
      var right = s.textAlign === "right" || s.textAlign === "end";
      ctx.textAlign = right ? "right" : "left";
      ctx.fillText(t, (right ? l.right : l.left) - ox, y);
    });
  }
  function draw(table, path) {
    var box = table.getBoundingClientRect();
    var w = Math.ceil(Math.max(box.width, table.scrollWidth)), h = Math.ceil(box.height) + EXTRA;
    var k = scaleFor(w, h), cv = document.createElement("canvas");
    cv.width = Math.round(w * k); cv.height = Math.round(h * k);
    var ctx = cv.getContext("2d");
    ctx.scale(k, k);
    var walk = document.createTreeWalker(table, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT, {
      acceptNode: function (n) {
        return n.nodeType === 1 && !shown(n) ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT;
      } });
    paintBox(ctx, table, box.left, box.top);
    for (var n = walk.nextNode(); n; n = walk.nextNode()) {
      if (n.nodeType === 1) paintBox(ctx, n, box.left, box.top);
      else if (n.nodeValue.trim()) paintText(ctx, n, box.left, box.top);
    }
    ctx.font = "10px Inter, -apple-system, sans-serif";
    if ("letterSpacing" in ctx) ctx.letterSpacing = "0px";
    ctx.fillStyle = MUTED; ctx.textAlign = "right"; ctx.textBaseline = "alphabetic";
    ctx.fillText(byline(path), w - 2, h - 8);
    return cv;
  }

  /* ---- Tabulator: every open row as a plain table ---- */
  function plainTable(tab) {
    var cols = tab.getColumns().filter(function (c) { return c.isVisible(); });
    var t = document.createElement("table");
    t.style.cssText = "position:absolute;left:-99999px;top:0;border-collapse:collapse;"
      + "font:13px Inter,-apple-system,sans-serif;color:" + INK
      + ";font-variant-numeric:tabular-nums";
    function cell(tag, text, right, css) {
      var c = document.createElement(tag);
      c.textContent = text;
      c.style.cssText = "padding:5px 12px;white-space:nowrap;text-align:"
        + (right ? "right" : "left") + ";" + css;
      return c;
    }
    var right = cols.map(function (c, i) { return i > 0; });
    var head = t.insertRow();
    cols.forEach(function (c, i) {
      var title = c.getElement().querySelector(".tabulator-col-title");
      head.appendChild(cell("th", title ? title.textContent.trim() : "", right[i],
        "font-size:11px;font-weight:600;color:" + MUTED + ";border-bottom:1px solid " + RULE));
    });
    (tab.rowManager.getDisplayRows()).forEach(function (row) {
      row = row.getComponent();
      var tr = t.insertRow(), depth = 0, p = row;
      while ((p = p.getTreeParent && p.getTreeParent())) depth++;
      var group = row.getData().kind === "group";
      cols.forEach(function (c, i) {
        var copy = row.getCell(c).getElement().cloneNode(true);
        copy.querySelectorAll(".pivot-charts,.pivot-n,.pivot-chev,.tabulator-data-tree-control,.tabulator-data-tree-branch")
          .forEach(function (x) { x.remove(); });
        var text = copy.textContent.replace(/[│▾▸]/g, "").trim();
        tr.appendChild(cell("td", text, right[i], "border-top:1px solid " + RULE
          + (i === 0 ? ";padding-left:" + (12 + depth * 18) + "px" : "")
          + (group ? ";font-weight:600" : "")));
      });
    });
    return t;
  }

  /* ---- page wiring ---- */
  function headingFor(el) {
    var hs = document.querySelectorAll("#tab-body h2, #tab-body h3"), best = "";
    hs.forEach(function (h) {
      if (h.compareDocumentPosition(el) & 4 && !el.contains(h)) best = h.textContent;
    });
    return best;
  }
  function save(cv, name) {
    cv.toBlob(function (b) {
      var a = document.createElement("a"), u = URL.createObjectURL(b);
      a.href = u; a.download = name;
      document.body.appendChild(a); a.click(); a.remove();
      setTimeout(function () { URL.revokeObjectURL(u); }, 10000);
    }, "image/png");
  }
  // The element a button belongs to: the one just before its row.
  function picture(target) {
    if (target.classList.contains("tabulator")) {
      var t = plainTable(window._pivotTable);
      document.body.appendChild(t);
      try { return draw(t, location.pathname); } finally { t.remove(); }
    }
    return draw(target.matches("table") ? target : target.querySelector("table"), location.pathname);
  }
  function attach() {
    document.querySelectorAll("#tab-body table, #tab-body .tabulator").forEach(function (t) {
      if (t.closest(".itk-no-download") || (t.tagName === "TABLE" && t.closest(".tabulator"))) return;
      if (t.tagName === "TABLE" && (t.rows.length < 2 || t.parentElement.closest("table"))) return;
      var at = t, p = t.parentElement;
      if (t.tagName === "TABLE" && /auto|scroll/.test(getComputedStyle(p).overflowX)
          && p.children.length === 1) at = p;             // outside a sideways scroller
      var next = at.nextElementSibling;
      if (next && next.classList.contains("itk-dl-row")) return;
      at.insertAdjacentHTML("afterend", '<div class="itk-dl-row"><button type="button" '
        + 'class="itk-dl" title="Download this table as a transparent PNG">Download</button></div>');
    });
  }
  function wire() {
    document.addEventListener("DOMContentLoaded", attach);
    document.addEventListener("htmx:afterSettle", attach);
    // one listener for all: buttons restored from the browser's history work too
    document.addEventListener("click", function (e) {
      var b = e.target.closest && e.target.closest(".itk-dl");
      if (!b) return;
      var target = b.parentElement.previousElementSibling;
      document.fonts.ready.then(function () {
        save(picture(target), fileName(headingFor(target), location.pathname, new Date()));
      });
    });
  }

  return { isPaper: isPaper, scaleFor: scaleFor, fileName: fileName, byline: byline,
           draw: draw, picture: picture, attach: attach, wire: wire };
});
