(function () {
  "use strict";

  var state = {
    tab: "logs",
    logs: { rows: [], aggregates: null, cursor: "", target: "logs" },
    tail: {
      source: null,
      socket: null,
      paused: false,
      opened: false,
      events: [],
      pausedBuffer: [],
      dropped: 0,
      stamps: []
    },
    services: { rows: [], sortKey: "request_count", sortDir: -1 },
    trace: { data: null, selected: null }
  };

  var els = {};

  function $(id) {
    return document.getElementById(id);
  }

  function escapeHTML(value) {
    return String(value == null ? "" : value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function fmtNum(value, digits) {
    var n = Number(value);
    if (!isFinite(n)) {
      return "0";
    }
    return n.toLocaleString(undefined, {
      maximumFractionDigits: digits == null ? 2 : digits
    });
  }

  function fmtTime(value) {
    if (!value) {
      return "";
    }
    var d = new Date(value);
    if (isNaN(d.getTime())) {
      return String(value);
    }
    return d.toISOString().replace("T", " ").replace("Z", "Z");
  }

  function show(el, on) {
    if (!el) {
      return;
    }
    el.classList.toggle("hidden", !on);
  }

  function setBanner(el, message) {
    if (!el) {
      return;
    }
    if (!message) {
      el.textContent = "";
      show(el, false);
      return;
    }
    el.textContent = message;
    show(el, true);
  }

  function apiError(payload, fallback) {
    if (!payload) {
      return fallback;
    }
    var msg = payload.message || payload.error || fallback;
    if (payload.snippet || payload.token) {
      msg += " (line " + payload.line + ", column " + payload.column + ")";
      if (payload.snippet) {
        msg += " — " + payload.snippet;
      }
    }
    return msg;
  }

  function request(path, options) {
    var opts = options || {};
    return fetch(path, opts).then(function (res) {
      var type = res.headers.get("Content-Type") || "";
      var parse = type.indexOf("application/json") >= 0 ? res.json() : res.text();
      return parse.then(function (body) {
        if (!res.ok) {
          var err = new Error(typeof body === "string" ? body || res.statusText : apiError(body, res.statusText));
          err.status = res.status;
          err.body = body;
          throw err;
        }
        return body;
      });
    });
  }

  function setTab(tab, push) {
    state.tab = tab;
    document.querySelectorAll(".tab").forEach(function (btn) {
      btn.classList.toggle("is-active", btn.getAttribute("data-tab") === tab);
    });
    document.querySelectorAll(".panel").forEach(function (panel) {
      panel.classList.toggle("is-active", panel.getAttribute("data-panel") === tab);
    });
    var path = tab === "logs" ? "/" : "/ui/" + tab;
    if (push !== false && location.pathname !== path) {
      history.pushState({ tab: tab }, "", path);
    }
    if (tab === "services") {
      loadServices();
    }
    if (tab === "alerts") {
      loadAlerts();
    }
  }

  function tabFromPath(pathname) {
    if (pathname.indexOf("/ui/") === 0) {
      var name = pathname.slice(4).split("/")[0];
      if (name === "tail" || name === "traces" || name === "services" || name === "alerts" || name === "logs") {
        return name;
      }
    }
    return "logs";
  }

  function severityPill(value) {
    var sev = String(value || "info").toLowerCase();
    return '<span class="sev sev-' + escapeHTML(sev) + '">' + escapeHTML(sev) + "</span>";
  }

  function traceLink(id) {
    if (!id) {
      return "";
    }
    return '<button type="button" class="linkish" data-trace="' + escapeHTML(id) + '">' + escapeHTML(id) + "</button>";
  }

  function openDrawer(record) {
    $("row-drawer-body").textContent = JSON.stringify(record, null, 2);
    show($("row-drawer"), true);
  }

  function jumpToTrace(id) {
    if (!id) {
      return;
    }
    $("trace-id").value = id;
    setTab("traces");
    loadTrace(id);
  }

  function runQuery(append) {
    var query = $("log-query").value.trim();
    var target = $("log-target").value;
    var range = $("log-range").value;
    if (!query) {
      setBanner($("log-error"), "Query is required.");
      return;
    }
    setBanner($("log-error"), "");
    var body = {
      query: query,
      target: target,
      start: range,
      limit: 100
    };
    if (append && state.logs.cursor) {
      body.cursor = state.logs.cursor;
    }
    $("log-stats").textContent = "Running query…";
    request("/v1/query", {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify(body)
    }).then(function (payload) {
      renderQuery(payload, append);
    }).catch(function (err) {
      $("log-stats").textContent = "Query failed.";
      setBanner($("log-error"), err.message);
    });
  }

  function renderQuery(payload, append) {
    var stats = payload.stats || {};
    $("log-stats").innerHTML =
      "duration_ms <strong>" + fmtNum(stats.duration_ms, 2) + "</strong>" +
      " · blocks_scanned <strong>" + fmtNum(stats.blocks_scanned, 0) + "</strong>" +
      " · blocks_pruned <strong>" + fmtNum(stats.blocks_pruned, 0) + "</strong>" +
      " · rows_matched <strong>" + fmtNum(stats.rows_matched, 0) + "</strong>" +
      (stats.truncated ? " · truncated" : "");

    state.logs.cursor = payload.next_cursor || "";
    state.logs.target = payload.target || "logs";
    show($("log-more"), Boolean(payload.has_more && payload.next_cursor));

    if (payload.aggregates) {
      state.logs.aggregates = append && state.logs.aggregates
        ? state.logs.aggregates.concat(payload.aggregates)
        : payload.aggregates.slice();
      state.logs.rows = [];
      renderAggregateTable(state.logs.aggregates);
      return;
    }

    var rows = payload.target === "spans" ? (payload.spans || []) : (payload.logs || []);
    state.logs.aggregates = null;
    state.logs.rows = append ? state.logs.rows.concat(rows) : rows;
    if (payload.target === "spans") {
      renderSpanTable(state.logs.rows);
    } else {
      renderLogTable(state.logs.rows);
    }
  }

  function renderLogTable(rows) {
    var table = $("log-table");
    show($("log-empty"), rows.length === 0);
    show(table, rows.length > 0);
    table.querySelector("thead").innerHTML = "<tr><th>Time</th><th>Severity</th><th>Service</th><th>Body</th><th>Trace</th></tr>";
    table.querySelector("tbody").innerHTML = rows.map(function (row, idx) {
      return "<tr data-idx=\"" + idx + "\">" +
        "<td class=\"mono\">" + escapeHTML(fmtTime(row.timestamp)) + "</td>" +
        "<td>" + severityPill(row.severity) + "</td>" +
        "<td>" + escapeHTML(row.service) + "</td>" +
        "<td class=\"clip\">" + escapeHTML(row.body) + "</td>" +
        "<td>" + traceLink(row.trace_id) + "</td>" +
        "</tr>";
    }).join("");
  }

  function renderSpanTable(rows) {
    var table = $("log-table");
    show($("log-empty"), rows.length === 0);
    show(table, rows.length > 0);
    table.querySelector("thead").innerHTML = "<tr><th>Start</th><th>Service</th><th>Name</th><th>Duration</th><th>Status</th><th>Trace</th></tr>";
    table.querySelector("tbody").innerHTML = rows.map(function (row, idx) {
      return "<tr data-idx=\"" + idx + "\">" +
        "<td class=\"mono\">" + escapeHTML(fmtTime(row.start_time)) + "</td>" +
        "<td>" + escapeHTML(row.service) + "</td>" +
        "<td class=\"clip\">" + escapeHTML(row.name) + "</td>" +
        "<td class=\"num\">" + fmtNum(row.duration_ms, 2) + " ms</td>" +
        "<td>" + severityPill(row.status === "error" ? "error" : "info") + " " + escapeHTML(row.status) + "</td>" +
        "<td>" + traceLink(row.trace_id) + "</td>" +
        "</tr>";
    }).join("");
  }

  function renderAggregateTable(rows) {
    var table = $("log-table");
    show($("log-empty"), rows.length === 0);
    show(table, rows.length > 0);
    table.querySelector("thead").innerHTML = "<tr><th>Labels</th><th>Value</th><th>Count</th></tr>";
    table.querySelector("tbody").innerHTML = rows.map(function (row, idx) {
      return "<tr data-idx=\"" + idx + "\">" +
        "<td class=\"mono\">" + escapeHTML(JSON.stringify(row.labels || {})) + "</td>" +
        "<td class=\"num\">" + fmtNum(row.value, 4) + "</td>" +
        "<td class=\"num\">" + fmtNum(row.count, 0) + "</td>" +
        "</tr>";
    }).join("");
  }

  function tailParams() {
    var params = new URLSearchParams();
    var query = $("tail-query").value.trim();
    if (query) {
      params.set("query", query);
    }
    params.set("target", $("tail-target").value);
    return params.toString();
  }

  function setTailStatus(text, kind) {
    var pill = $("tail-status");
    pill.textContent = text;
    pill.className = "pill " + (kind || "pill-muted");
  }

  function disconnectTail() {
    if (state.tail.source) {
      state.tail.source.close();
      state.tail.source = null;
    }
    if (state.tail.socket) {
      state.tail.socket.close();
      state.tail.socket = null;
    }
    $("tail-connect").textContent = "Connect";
    $("tail-pause").disabled = true;
    $("tail-pause").textContent = "Pause";
    state.tail.paused = false;
    state.tail.opened = false;
    state.tail.pausedBuffer = [];
    setTailStatus("disconnected", "pill-muted");
  }

  function connectTail() {
    if (state.tail.source || state.tail.socket) {
      disconnectTail();
      return;
    }
    setBanner($("tail-error"), "");
    var transport = $("tail-transport").value;
    var qs = tailParams();
    if (transport === "ws") {
      var proto = location.protocol === "https:" ? "wss://" : "ws://";
      var socket = new WebSocket(proto + location.host + "/v1/tail/ws?" + qs);
      state.tail.socket = socket;
      socket.onopen = function () {
        state.tail.opened = true;
        setTailStatus("live websocket", "pill-ok");
      };
      socket.onmessage = function (ev) {
        var msg = JSON.parse(ev.data);
        if (msg.type === "log" || msg.type === "span") {
          pushTailEvent(msg.type, msg.data || {});
        } else if (msg.type === "stats") {
          updateDropped(msg.data || {});
        } else if (msg.type === "error") {
          setBanner($("tail-error"), msg.error || "tail error");
        }
      };
      socket.onerror = function () {
        setBanner($("tail-error"), "WebSocket connection failed. Check the CQL filter and target.");
      };
      socket.onclose = function () {
        if (state.tail.socket === socket) {
          state.tail.socket = null;
          $("tail-connect").textContent = "Connect";
          $("tail-pause").disabled = true;
          $("tail-pause").textContent = "Pause";
          state.tail.paused = false;
          setTailStatus("disconnected", "pill-muted");
        }
      };
    } else {
      var source = new EventSource("/v1/tail?" + qs);
      state.tail.source = source;
      source.addEventListener("log", function (ev) {
        pushTailEvent("log", JSON.parse(ev.data));
      });
      source.addEventListener("span", function (ev) {
        pushTailEvent("span", JSON.parse(ev.data));
      });
      source.addEventListener("stats", function (ev) {
        updateDropped(JSON.parse(ev.data));
      });
      source.onopen = function () {
        state.tail.opened = true;
        setTailStatus("live sse", "pill-ok");
      };
      source.onerror = function () {
        if (!state.tail.opened) {
          disconnectTail();
          setBanner($("tail-error"), "Live tail connection failed. Check the CQL filter and target.");
          return;
        }
        setBanner($("tail-error"), "EventSource disconnected.");
      };
    }
    $("tail-connect").textContent = "Disconnect";
    $("tail-pause").disabled = false;
  }

  function updateDropped(stats) {
    var dropped = stats.subscriber_dropped;
    if (dropped == null) {
      dropped = stats.dropped || 0;
    }
    state.tail.dropped = dropped;
    $("tail-dropped").textContent = String(dropped);
  }

  function pushTailEvent(kind, data) {
    var now = Date.now();
    state.tail.stamps.push(now);
    state.tail.stamps = state.tail.stamps.filter(function (ts) { return now - ts <= 1000; });
    $("tail-eps").textContent = state.tail.stamps.length.toFixed(1);
    if (state.tail.paused) {
      state.tail.pausedBuffer.push({ kind: kind, data: data });
      return;
    }
    state.tail.events.push({ kind: kind, data: data });
    if (state.tail.events.length > 500) {
      state.tail.events.shift();
    }
    renderTail();
  }

  function renderTail() {
    var stream = $("tail-stream");
    var empty = $("tail-empty");
    if (state.tail.events.length === 0) {
      stream.innerHTML = "";
      stream.hidden = true;
      show(empty, true);
      empty.textContent = (state.tail.source || state.tail.socket)
        ? "Waiting for live events."
        : "Connect to stream live logs and spans.";
      return;
    }
    show(empty, false);
    stream.hidden = false;
    stream.innerHTML = state.tail.events.map(function (item, idx) {
      var row = item.data || {};
      if (item.kind === "span") {
        return "<div class=\"stream-row\" data-idx=\"" + idx + "\">" +
          "<span class=\"mono\">" + escapeHTML(fmtTime(row.start_time)) + "</span>" +
          "<span>" + severityPill(row.status === "error" ? "error" : "info") + "</span>" +
          "<span>" + escapeHTML(row.service) + "</span>" +
          "<span>" + escapeHTML(row.name) + " · " + fmtNum(row.duration_ms, 2) + " ms " + traceLink(row.trace_id) + "</span>" +
          "</div>";
      }
      return "<div class=\"stream-row\" data-idx=\"" + idx + "\">" +
        "<span class=\"mono\">" + escapeHTML(fmtTime(row.timestamp)) + "</span>" +
        "<span>" + severityPill(row.severity) + "</span>" +
        "<span>" + escapeHTML(row.service) + "</span>" +
        "<span>" + escapeHTML(row.body) + " " + traceLink(row.trace_id) + "</span>" +
        "</div>";
    }).join("");
    if ($("tail-autoscroll").checked) {
      stream.scrollTop = stream.scrollHeight;
    }
  }

  function loadTrace(id) {
    var traceID = (id || $("trace-id").value).trim();
    if (!traceID) {
      setBanner($("trace-error"), "Trace ID is required.");
      return;
    }
    $("trace-id").value = traceID;
    setBanner($("trace-error"), "");
    show($("trace-empty"), false);
    $("trace-summary").textContent = "Loading trace…";
    request("/v1/traces/" + encodeURIComponent(traceID), { headers: { Accept: "application/json" } })
      .then(function (payload) {
        state.trace.data = payload;
        state.trace.selected = null;
        renderTrace(payload);
      })
      .catch(function (err) {
        state.trace.data = null;
        $("trace-waterfall").innerHTML = "";
        show($("trace-inspector"), false);
        $("trace-summary").textContent = "Trace lookup failed.";
        show($("trace-empty"), true);
        setBanner($("trace-error"), err.message);
      });
  }

  function serviceColor(name) {
    var hash = 0;
    String(name || "").split("").forEach(function (ch) {
      hash = ((hash << 5) - hash) + ch.charCodeAt(0);
      hash |= 0;
    });
    var hue = Math.abs(hash) % 360;
    return "hsl(" + hue + " 55% 48%)";
  }

  function renderTrace(payload) {
    var spans = payload.spans || [];
    $("trace-summary").innerHTML =
      "trace <strong class=\"mono\">" + escapeHTML(payload.trace_id) + "</strong>" +
      " · " + escapeHTML(payload.root_service || "") + " / " + escapeHTML(payload.root_operation || "") +
      " · duration_ms <strong>" + fmtNum(payload.duration_ms, 2) + "</strong>" +
      " · spans <strong>" + fmtNum(payload.span_count, 0) + "</strong>" +
      " · errors <strong>" + fmtNum(payload.error_count, 0) + "</strong>";
    show($("trace-empty"), spans.length === 0);
    var total = Number(payload.duration_ms) || 1;
    $("trace-waterfall").innerHTML = spans.map(function (span, idx) {
      var left = Math.max(0, (Number(span.start_offset_ms) / total) * 100);
      var width = Math.max(0.6, (Number(span.duration_ms) / total) * 100);
      var flags = "";
      if (span.on_critical_path) {
        flags += '<span class="pill pill-warn">critical</span>';
      }
      if (span.has_error) {
        flags += '<span class="pill pill-error">error</span>';
      }
      if (span.orphan) {
        flags += '<span class="pill pill-warn">orphan</span>';
      }
      if (span.clock_skew) {
        flags += '<span class="pill pill-warn">clock skew</span>';
      }
      return "<div class=\"span-row\" data-idx=\"" + idx + "\">" +
        "<div class=\"span-meta\" style=\"padding-left:" + (Number(span.depth) * 14) + "px\">" +
        "<span class=\"span-name\">" + escapeHTML(span.name) + "</span>" +
        "<span class=\"span-svc\">" + escapeHTML(span.service) + " · self " + fmtNum(span.self_time_ms, 2) + " ms</span>" +
        "<div class=\"span-flags\">" + flags + "</div>" +
        "</div>" +
        "<div class=\"span-track\"><div class=\"span-bar" +
        (span.on_critical_path ? " critical" : "") +
        (span.has_error ? " error" : "") +
        "\" style=\"left:" + left + "%;width:" + width + "%;background:" +
        (span.has_error ? "#ff6b7a" : serviceColor(span.service)) + "\"></div></div>" +
        "<div class=\"num\">" + fmtNum(span.duration_ms, 2) + " ms</div>" +
        "</div>";
    }).join("");
    show($("trace-inspector"), false);
  }

  function inspectSpan(span) {
    state.trace.selected = span;
    var attrs = span.attributes || {};
    var labels = span.labels || {};
    var html = "<dl class=\"kv\">" +
      "<dt>span_id</dt><dd>" + escapeHTML(span.span_id) + "</dd>" +
      "<dt>parent</dt><dd>" + escapeHTML(span.parent_span_id || "—") + "</dd>" +
      "<dt>service</dt><dd>" + escapeHTML(span.service) + "</dd>" +
      "<dt>kind</dt><dd>" + escapeHTML(span.kind) + "</dd>" +
      "<dt>status</dt><dd>" + escapeHTML(span.status) + "</dd>" +
      "<dt>duration_ms</dt><dd>" + fmtNum(span.duration_ms, 3) + "</dd>" +
      "<dt>self_time_ms</dt><dd>" + fmtNum(span.self_time_ms, 3) + "</dd>" +
      "<dt>start_offset_ms</dt><dd>" + fmtNum(span.start_offset_ms, 3) + "</dd>" +
      "<dt>start</dt><dd>" + escapeHTML(span.start_time) + "</dd>" +
      "<dt>end</dt><dd>" + escapeHTML(span.end_time) + "</dd>" +
      "</dl><h3>Labels</h3><pre class=\"mono\">" + escapeHTML(JSON.stringify(labels, null, 2)) +
      "</pre><h3>Attributes</h3><pre class=\"mono\">" + escapeHTML(JSON.stringify(attrs, null, 2)) + "</pre>";
    if (span.status_message) {
      html = "<p>" + escapeHTML(span.status_message) + "</p>" + html;
    }
    $("trace-inspector-body").innerHTML = html;
    show($("trace-inspector"), true);
  }

  function loadServices() {
    var range = $("svc-range").value;
    setBanner($("svc-error"), "");
    Promise.all([
      request("/v1/services?start=" + encodeURIComponent(range), { headers: { Accept: "application/json" } }),
      request("/v1/services/graph?start=" + encodeURIComponent(range), { headers: { Accept: "application/json" } })
    ]).then(function (pair) {
      var services = (pair[0] && pair[0].services) || [];
      var graph = pair[1] || { nodes: [], edges: [] };
      state.services.rows = services.slice();
      show($("svc-empty"), services.length === 0 && (!(graph.nodes) || graph.nodes.length === 0));
      renderServiceTable();
      renderServiceGraph(graph);
    }).catch(function (err) {
      setBanner($("svc-error"), err.message);
    });
  }

  function renderServiceTable() {
    var rows = state.services.rows.slice().sort(function (a, b) {
      var key = state.services.sortKey;
      var av = a[key];
      var bv = b[key];
      if (typeof av === "string") {
        return state.services.sortDir * String(av).localeCompare(String(bv));
      }
      return state.services.sortDir * ((Number(av) || 0) - (Number(bv) || 0));
    });
    $("svc-table").querySelector("tbody").innerHTML = rows.map(function (row) {
      return "<tr>" +
        "<td>" + escapeHTML(row.service) + "</td>" +
        "<td class=\"num\">" + fmtNum(row.request_count, 0) + "</td>" +
        "<td class=\"num\">" + fmtNum((row.error_rate || 0) * 100, 2) + "%</td>" +
        "<td class=\"num\">" + fmtNum(row.avg_duration_ms, 2) + "</td>" +
        "<td class=\"num\">" + fmtNum(row.p50_ms, 2) + "</td>" +
        "<td class=\"num\">" + fmtNum(row.p95_ms, 2) + "</td>" +
        "<td class=\"num\">" + fmtNum(row.p99_ms, 2) + "</td>" +
        "</tr>";
    }).join("");
  }

  function renderServiceGraph(graph) {
    var svg = $("svc-graph");
    var nodes = graph.nodes || [];
    var edges = graph.edges || [];
    var width = 960;
    var height = 420;
    var cx = width / 2;
    var cy = height / 2;
    var radius = Math.min(width, height) * 0.34;
    var positions = {};
    var incoming = {};
    nodes.forEach(function (node) { incoming[node.service] = 0; });
    edges.forEach(function (edge) {
      incoming[edge.target] = (incoming[edge.target] || 0) + 1;
    });
    var layers = {};
    var remaining = nodes.map(function (node) { return node.service; });
    var depth = 0;
    while (remaining.length && depth < nodes.length + 1) {
      var layer = remaining.filter(function (name) { return (incoming[name] || 0) === 0; });
      if (layer.length === 0) {
        layer = remaining.slice();
      }
      layer.forEach(function (name) { layers[name] = depth; });
      remaining = remaining.filter(function (name) { return layer.indexOf(name) < 0; });
      edges.forEach(function (edge) {
        if (layer.indexOf(edge.source) >= 0) {
          incoming[edge.target] = Math.max(0, (incoming[edge.target] || 0) - 1);
        }
      });
      depth += 1;
    }
    var maxLayer = 0;
    Object.keys(layers).forEach(function (name) {
      if (layers[name] > maxLayer) {
        maxLayer = layers[name];
      }
    });
    var grouped = {};
    nodes.forEach(function (node) {
      var layer = layers[node.service] || 0;
      grouped[layer] = grouped[layer] || [];
      grouped[layer].push(node.service);
    });
    Object.keys(grouped).forEach(function (layerKey) {
      var layer = Number(layerKey);
      var names = grouped[layer];
      names.forEach(function (name, i) {
        var x = maxLayer === 0 ? cx : 140 + (layer * (680 / Math.max(maxLayer, 1)));
        var y = names.length === 1 ? cy : 80 + (i * (260 / Math.max(names.length - 1, 1)));
        positions[name] = { x: x, y: y };
      });
    });
    var markup = '<defs><marker id="arrow" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#4d647f"></path></marker></defs>';
    edges.forEach(function (edge) {
      var from = positions[edge.source];
      var to = positions[edge.target];
      if (!from || !to) {
        return;
      }
      var mx = (from.x + to.x) / 2;
      var my = (from.y + to.y) / 2;
      var dx = to.x - from.x;
      var dy = to.y - from.y;
      var len = Math.sqrt(dx * dx + dy * dy) || 1;
      var ox = (-dy / len) * 16;
      var oy = (dx / len) * 16;
      markup += '<path class="graph-edge" d="M' + from.x + " " + from.y + " L" + to.x + " " + to.y + '"></path>';
      markup += '<text class="graph-edge-label" x="' + (mx + ox) + '" y="' + (my + oy) + '" text-anchor="middle">' +
        escapeHTML(String(edge.call_count) + " · p95 " + fmtNum(edge.p95_ms, 1) + "ms · err " + fmtNum((edge.error_rate || 0) * 100, 1) + "%") +
        "</text>";
    });
    nodes.forEach(function (node) {
      var pos = positions[node.service];
      markup += '<g class="graph-node" transform="translate(' + pos.x + " " + pos.y + ')">' +
        '<circle r="22"></circle>' +
        '<text text-anchor="middle" y="40">' + escapeHTML(node.service) + "</text>" +
        "</g>";
    });
    if (nodes.length === 0) {
      markup += '<text x="480" y="210" text-anchor="middle" fill="#8ea0b5">No service edges in this window.</text>';
    }
    svg.innerHTML = markup;
  }

  function parseMetrics(text) {
    var out = {};
    String(text || "").split("\n").forEach(function (line) {
      if (!line || line.charAt(0) === "#") {
        return;
      }
      var parts = line.trim().split(/\s+/);
      if (parts.length >= 2) {
        out[parts[0]] = Number(parts[1]);
      }
    });
    return out;
  }

  function kpiCard(label, value) {
    return '<div class="kpi"><span>' + escapeHTML(label) + "</span><strong>" + escapeHTML(String(value)) + "</strong></div>";
  }

  function loadAlerts() {
    setBanner($("rule-error"), "");
    Promise.all([
      request("/v1/stats", { headers: { Accept: "application/json" } }),
      request("/v1/alerts", { headers: { Accept: "application/json" } }),
      request("/v1/alerts/rules", { headers: { Accept: "application/json" } }),
      request("/v1/alerts/history", { headers: { Accept: "application/json" } }),
      fetch("/metrics").then(function (res) { return res.text(); })
    ]).then(function (parts) {
      var stats = parts[0] || {};
      var alerts = (parts[1] && parts[1].alerts) || [];
      var rules = (parts[2] && parts[2].rules) || [];
      var events = (parts[3] && parts[3].events) || [];
      var metrics = parseMetrics(parts[4]);
      var storage = stats.storage || {};
      var ingest = stats.ingest || {};
      $("kpi-grid").innerHTML =
        kpiCard("Logs stored", fmtNum(storage.log_count, 0)) +
        kpiCard("Spans stored", fmtNum(storage.span_count, 0)) +
        kpiCard("Blocks", fmtNum(storage.block_count, 0)) +
        kpiCard("Ingest logs", fmtNum(ingest.accepted_logs, 0)) +
        kpiCard("Ingest spans", fmtNum(ingest.accepted_spans, 0)) +
        kpiCard("Tail subscribers", fmtNum(metrics.chronicle_tail_subscribers_active || 0, 0)) +
        kpiCard("Tail dropped", fmtNum(metrics.chronicle_tail_events_dropped_total || 0, 0)) +
        kpiCard("Alert rules", fmtNum(rules.length, 0)) +
        kpiCard("Firing", fmtNum(metrics.chronicle_alert_firing || alerts.filter(function (a) { return a.state === "firing"; }).length, 0)) +
        kpiCard("Pending", fmtNum(metrics.chronicle_alert_pending || alerts.filter(function (a) { return a.state === "pending"; }).length, 0));

      var firing = alerts.filter(function (a) { return a.state === "firing"; }).length;
      var pending = alerts.filter(function (a) { return a.state === "pending"; }).length;
      $("alert-badges").innerHTML =
        '<span class="pill pill-error">firing ' + firing + "</span> " +
        '<span class="pill pill-warn">pending ' + pending + "</span>";

      show($("alert-active-empty"), alerts.length === 0);
      show($("alert-active"), alerts.length > 0);
      $("alert-active").querySelector("tbody").innerHTML = alerts.map(function (alert) {
        return "<tr>" +
          "<td>" + severityPill(alert.state === "firing" ? "error" : "warning") + " " + escapeHTML(alert.state) + "</td>" +
          "<td>" + escapeHTML(alert.rule_name) + "</td>" +
          "<td>" + severityPill(alert.severity) + "</td>" +
          "<td class=\"num\">" + fmtNum(alert.value, 3) + " " + escapeHTML(alert.condition) + " " + fmtNum(alert.threshold, 3) + "</td>" +
          "<td class=\"mono\">" + escapeHTML(alert.group_key) + "</td>" +
          "</tr>";
      }).join("");

      show($("rule-empty"), rules.length === 0);
      show($("rule-table"), rules.length > 0);
      $("rule-table").querySelector("tbody").innerHTML = rules.map(function (rule) {
        return "<tr>" +
          "<td>" + escapeHTML(rule.name) + "</td>" +
          "<td class=\"mono clip\">" + escapeHTML(rule.query) + "</td>" +
          "<td class=\"mono\">" + escapeHTML(rule.condition) + " " + fmtNum(rule.threshold, 3) + "</td>" +
          "<td>" + severityPill(rule.severity) + "</td>" +
          "<td>" + (rule.enabled ? "yes" : "no") + "</td>" +
          "<td>" +
          "<button type=\"button\" class=\"btn\" data-eval=\"" + escapeHTML(rule.id) + "\">Evaluate</button> " +
          "<button type=\"button\" class=\"btn btn-danger\" data-del=\"" + escapeHTML(rule.id) + "\">Delete</button>" +
          "</td></tr>";
      }).join("");

      show($("history-empty"), events.length === 0);
      show($("history-table"), events.length > 0);
      $("history-table").querySelector("tbody").innerHTML = events.slice().reverse().map(function (event) {
        return "<tr>" +
          "<td class=\"mono\">" + escapeHTML(fmtTime(event.at)) + "</td>" +
          "<td>" + escapeHTML(event.rule_name) + "</td>" +
          "<td>" + escapeHTML(event.from) + " → " + escapeHTML(event.to) + "</td>" +
          "<td class=\"num\">" + fmtNum(event.value, 3) + "</td>" +
          "<td>" + severityPill(event.severity) + "</td>" +
          "</tr>";
      }).join("");
    }).catch(function (err) {
      setBanner($("rule-error"), err.message);
    });
  }

  function createRule(ev) {
    ev.preventDefault();
    var form = $("rule-form");
    var data = new FormData(form);
    var payload = {
      name: String(data.get("name") || "").trim(),
      query: String(data.get("query") || "").trim(),
      target: String(data.get("target") || "logs"),
      condition: String(data.get("condition") || ">"),
      threshold: Number(data.get("threshold") || 0),
      window: String(data.get("window") || "5m"),
      interval: String(data.get("interval") || "30s"),
      "for": String(data.get("for") || "0s"),
      cooldown: String(data.get("cooldown") || "15m"),
      severity: String(data.get("severity") || "warning"),
      enabled: true
    };
    var webhook = String(data.get("webhook_url") || "").trim();
    if (webhook) {
      payload.webhook_url = webhook;
    }
    request("/v1/alerts/rules", {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify(payload)
    }).then(function () {
      form.reset();
      loadAlerts();
    }).catch(function (err) {
      setBanner($("rule-error"), err.message);
    });
  }

  function checkHealth() {
    request("/healthz", { headers: { Accept: "application/json" } }).then(function (payload) {
      var pill = $("health-pill");
      pill.textContent = payload.status === "ok" ? "healthy" : "degraded";
      pill.className = "pill " + (payload.status === "ok" ? "pill-ok" : "pill-warn");
    }).catch(function () {
      $("health-pill").textContent = "offline";
      $("health-pill").className = "pill pill-error";
    });
  }

  function bind() {
    document.querySelectorAll(".tab").forEach(function (btn) {
      btn.addEventListener("click", function () {
        setTab(btn.getAttribute("data-tab"));
      });
    });
    window.addEventListener("popstate", function () {
      setTab(tabFromPath(location.pathname), false);
    });

    $("log-run").addEventListener("click", function () { runQuery(false); });
    $("log-more").addEventListener("click", function () { runQuery(true); });
    $("log-query").addEventListener("keydown", function (ev) {
      if ((ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
        ev.preventDefault();
        runQuery(false);
      }
    });
    $("log-target").addEventListener("change", function () {
      var target = $("log-target").value;
      var query = $("log-query").value.trim();
      if (query === "logs" || query === "spans" || query === "") {
        $("log-query").value = target;
      }
    });
    $("log-chips").addEventListener("click", function (ev) {
      var chip = ev.target.closest(".chip");
      if (!chip) {
        return;
      }
      $("log-query").value = chip.getAttribute("data-query") || "";
      $("log-target").value = chip.getAttribute("data-target") || "logs";
      runQuery(false);
    });
    $("log-table").addEventListener("click", function (ev) {
      var traceBtn = ev.target.closest("[data-trace]");
      if (traceBtn) {
        ev.stopPropagation();
        jumpToTrace(traceBtn.getAttribute("data-trace"));
        return;
      }
      var row = ev.target.closest("tr[data-idx]");
      if (!row) {
        return;
      }
      var idx = Number(row.getAttribute("data-idx"));
      if (state.logs.aggregates) {
        openDrawer(state.logs.aggregates[idx]);
      } else {
        openDrawer(state.logs.rows[idx]);
      }
    });

    $("tail-connect").addEventListener("click", connectTail);
    $("tail-pause").addEventListener("click", function () {
      state.tail.paused = !state.tail.paused;
      $("tail-pause").textContent = state.tail.paused ? "Resume" : "Pause";
      setTailStatus(state.tail.paused ? "paused" : "live", state.tail.paused ? "pill-warn" : "pill-ok");
      if (!state.tail.paused && state.tail.pausedBuffer.length) {
        state.tail.pausedBuffer.forEach(function (item) {
          state.tail.events.push(item);
        });
        state.tail.pausedBuffer = [];
        if (state.tail.events.length > 500) {
          state.tail.events = state.tail.events.slice(-500);
        }
        renderTail();
      }
    });
    $("tail-clear").addEventListener("click", function () {
      state.tail.events = [];
      state.tail.pausedBuffer = [];
      renderTail();
    });
    $("tail-query").addEventListener("change", function () {
      if (state.tail.socket && state.tail.socket.readyState === 1) {
        state.tail.socket.send(JSON.stringify({
          query: $("tail-query").value.trim(),
          target: $("tail-target").value
        }));
      }
    });
    $("tail-stream").addEventListener("click", function (ev) {
      var traceBtn = ev.target.closest("[data-trace]");
      if (traceBtn) {
        ev.stopPropagation();
        jumpToTrace(traceBtn.getAttribute("data-trace"));
        return;
      }
      var row = ev.target.closest("[data-idx]");
      if (!row) {
        return;
      }
      openDrawer(state.tail.events[Number(row.getAttribute("data-idx"))]);
    });

    $("trace-run").addEventListener("click", function () { loadTrace(); });
    $("trace-id").addEventListener("keydown", function (ev) {
      if (ev.key === "Enter") {
        loadTrace();
      }
    });
    $("trace-waterfall").addEventListener("click", function (ev) {
      var row = ev.target.closest("[data-idx]");
      if (!row || !state.trace.data) {
        return;
      }
      document.querySelectorAll(".span-row").forEach(function (el) { el.classList.remove("is-selected"); });
      row.classList.add("is-selected");
      inspectSpan(state.trace.data.spans[Number(row.getAttribute("data-idx"))]);
    });
    $("trace-inspector-close").addEventListener("click", function () {
      show($("trace-inspector"), false);
    });

    $("svc-run").addEventListener("click", loadServices);
    $("svc-table").querySelector("thead").addEventListener("click", function (ev) {
      var th = ev.target.closest("[data-sort]");
      if (!th) {
        return;
      }
      var key = th.getAttribute("data-sort");
      if (state.services.sortKey === key) {
        state.services.sortDir *= -1;
      } else {
        state.services.sortKey = key;
        state.services.sortDir = key === "service" ? 1 : -1;
      }
      renderServiceTable();
    });

    $("rule-form").addEventListener("submit", createRule);
    $("rule-table").addEventListener("click", function (ev) {
      var evalBtn = ev.target.closest("[data-eval]");
      var delBtn = ev.target.closest("[data-del]");
      if (evalBtn) {
        request("/v1/alerts/rules/" + encodeURIComponent(evalBtn.getAttribute("data-eval")) + "/evaluate", {
          method: "POST",
          headers: { Accept: "application/json" }
        }).then(function (result) {
          var series = (result && result.series) || [];
          var summary = series.length
            ? series.map(function (row) {
              return (row.group_key || "default") + "=" + row.state + " (" + row.value + ")";
            }).join(", ")
            : "no series";
          setBanner($("rule-error"), "");
          $("rule-eval").textContent = "Evaluated " + (result.rule_name || "rule") + ": " + summary;
          show($("rule-eval"), true);
          loadAlerts();
        }).catch(function (err) {
          setBanner($("rule-error"), err.message);
        });
      }
      if (delBtn) {
        if (!window.confirm("Delete this alert rule?")) {
          return;
        }
        request("/v1/alerts/rules/" + encodeURIComponent(delBtn.getAttribute("data-del")), {
          method: "DELETE"
        }).then(function () { loadAlerts(); }).catch(function (err) {
          setBanner($("rule-error"), err.message);
        });
      }
    });

    $("row-drawer-close").addEventListener("click", function () {
      show($("row-drawer"), false);
    });
  }

  function init() {
    bind();
    setTab(tabFromPath(location.pathname), false);
    checkHealth();
    setInterval(checkHealth, 15000);
    setInterval(function () {
      var now = Date.now();
      state.tail.stamps = state.tail.stamps.filter(function (ts) { return now - ts <= 1000; });
      $("tail-eps").textContent = state.tail.stamps.length.toFixed(1);
    }, 500);
    setInterval(function () {
      if (state.tab === "alerts") {
        loadAlerts();
      }
    }, 10000);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
