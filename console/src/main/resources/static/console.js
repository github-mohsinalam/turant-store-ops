// Turant store console: polls one snapshot and redraws the page.
// No libraries. Every value goes in with textContent, never innerHTML,
// so data is always shown as text and never run as code.
"use strict";

// ---- settings ----
const STORE = document.body.dataset.store;        // from <body data-store="…">
const URL_SNAPSHOT = `/api/stores/${encodeURIComponent(STORE)}/snapshot`;
const PERIOD_MS = 5000;                           // P
const REQUEST_TIMEOUT_MS = 4000;                  // a hung request counts as failed
const OFFLINE_AFTER_MS = 2 * PERIOD_MS;           // no success for 2P: offline

// ---- words the manager reads (ops language) ----
const ALERT_NAMES = {
  not_started: "Not started",
  slow_picking: "Slow picking",
  awaiting_rider: "Waiting for rider",
  rider_not_collected: "Rider not collected",
};
const STAGE_NAMES = {
  received: "Received",
  picking: "Picking",
  picked: "Picked, to pack",
  packed: "Packed",
  rider_assigned: "Rider assigned",
};
const RESOLVED_BY = {
  picking_started: "picking started",
  line_picked: "last line picked",
  line_unavailable: "last line marked unavailable",
  packed: "packed",
  rider_assigned: "rider assigned",
  handover: "handed over",
  cancelled: "cancelled",
};

// ---- state kept between refreshes ----
let lastOkAt = null;     // browser clock: when the last snapshot arrived (measures the console)
let failingSince = null; // browser clock: first failure of the current outage
let lastSnapshot = null; // kept on screen while offline
let timer = null;

// ---- small helpers ----
const $ = (id) => document.getElementById(id);

function el(tag, className, text) {
  const e = document.createElement(tag);
  if (className) e.className = className;
  if (text !== undefined && text !== null) e.textContent = text;
  return e;
}

// 45 s · 6.2 min · 1 h 05 min
function duration(s) {
  if (s === null || s === undefined) return "–";
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${(s / 60).toFixed(1)} min`;
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  return `${h} h ${String(m).padStart(2, "0")} min`;
}

function clock(ms) {
  return new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function linesText(lines, max) {
  if (!lines.length) return "–";
  const shown = lines.slice(0, max).map((l) => `${l.name} ×${l.qty}`);
  const more = lines.length - shown.length;
  return more > 0 ? `${shown.join(", ")} +${more} more` : shown.join(", ");
}

function whoText(a) {
  if (a.alert_type === "rider_not_collected" && a.rider_id) return `Call rider ${a.rider_id}`;
  if (a.alert_type === "awaiting_rider") return "Escalate to fleet";
  if (a.alert_type === "slow_picking" && a.picker_id) return `Picker ${a.picker_id}`;
  if (a.alert_type === "not_started") return "No picker has started it";
  return a.picker_id ? `Picker ${a.picker_id}` : "";
}

// ---- drawing ----
function renderSnapshot(s) {
  $("store-id").textContent = s.store.store_id;
  $("store-name").textContent = s.store.store_name;
  document.title = `${s.header.at_risk > 0 ? `(${s.header.at_risk}) ` : ""}Turant · ${s.store.store_name}`;

  $("kpi-open").textContent = s.header.open_orders;
  $("kpi-risk").textContent = s.header.at_risk;
  $("kpi-risk").parentElement.classList.toggle("has-risk", s.header.at_risk > 0);
  $("kpi-worst").textContent = duration(s.header.worst_for_s);
  $("kpi-age").textContent = duration(s.freshness.data_age_s);

  // Needs action
  const cards = s.open_alerts.map((a) => {
    const card = $("tpl-alert").content.firstElementChild.cloneNode(true);
    card.querySelector(".alert-name").textContent = ALERT_NAMES[a.alert_type] || a.alert_type;
    card.querySelector(".for").textContent = duration(a.for_s);
    card.querySelector(".order-short").textContent = a.order_short;
    card.querySelector(".stage").textContent = STAGE_NAMES[a.stage] || a.stage || "";
    const ul = card.querySelector(".lines");
    a.pending_lines.forEach((l) => {
      const li = el("li");
      li.append(el("span", "", l.name), el("span", "qty", `×${l.qty}`));
      ul.append(li);
    });
    if (!a.pending_lines.length) ul.remove();
    card.querySelector(".who").textContent = whoText(a);
    return card;
  });
  $("alerts").replaceChildren(...cards);
  $("alerts-count").textContent = s.open_alerts.length || "";
  $("alerts-empty").hidden = s.open_alerts.length > 0;

  // Open orders
  const rows = s.orders.map((o) => {
    const tr = el("tr", o.alert_type ? "at-risk" : "");
    tr.append(el("td", "order-id", o.order_short));
    const stage = el("td");
    stage.append(el("span", o.alert_type ? "pill pill-risk" : "pill",
      o.alert_type ? ALERT_NAMES[o.alert_type] : (STAGE_NAMES[o.stage] || o.stage)));
    tr.append(stage);
    tr.append(el("td", "num", duration(o.in_stage_s)));
    tr.append(el("td", "pending", linesText(o.pending_lines, 3)));
    tr.append(el("td", "", o.rider_id ? `Rider ${o.rider_id}` : (o.picker_id ? `Picker ${o.picker_id}` : "–")));
    return tr;
  });
  $("orders").replaceChildren(...rows);
  $("orders-count").textContent = s.orders.length || "";
  $("orders-empty").hidden = s.orders.length > 0;

  // Recently resolved
  const items = s.recently_resolved.map((r) => {
    const li = el("li");
    const top = el("div", "res-top");
    top.append(el("span", "res-name", `${ALERT_NAMES[r.alert_type] || r.alert_type} · ${r.order_short}`),
               el("span", "lasted", `lasted ${duration(r.lasted_s)}`));
    li.append(top, el("div", "res-sub", `Resolved: ${RESOLVED_BY[r.resolved_by] || r.resolved_by}`));
    return li;
  });
  $("resolved").replaceChildren(...items);
  $("resolved-empty").hidden = s.recently_resolved.length > 0;
}

// The badge and banner: the screen says when it must not be trusted as live.
function renderStatus() {
  const badge = $("freshness");
  const text = $("freshness-text");
  const banner = $("banner");
  const now = Date.now();
  const offline = lastOkAt === null ? failingSince !== null : now - lastOkAt > OFFLINE_AFTER_MS;

  document.body.classList.toggle("offline", offline && lastSnapshot !== null);

  if (offline) {
    const since = failingSince ?? lastOkAt;
    badge.className = "badge badge-offline";
    text.textContent = `Offline since ${clock(since)}`;
    banner.className = "banner banner-offline";
    banner.textContent = lastSnapshot
      ? `Console offline since ${clock(since)}: showing the last data received, at ${clock(lastOkAt)}.`
      : "Console offline: no data received yet.";
    banner.hidden = false;
  } else if (lastSnapshot && lastSnapshot.freshness.stale) {
    const age = lastSnapshot.freshness.data_age_s;
    badge.className = "badge badge-behind";
    text.textContent = age === null ? "No data yet" : `Data ${duration(age)} old`;
    banner.className = "banner banner-behind";
    banner.textContent = age === null
      ? "No data from the pipeline yet for this store."
      : `Data is ${duration(age)} old: the pipeline may be behind, or the store is quiet.`;
    banner.hidden = false;
  } else if (lastSnapshot) {
    badge.className = "badge badge-live";
    text.textContent = `Live · data ${duration(lastSnapshot.freshness.data_age_s)} old`;
    banner.hidden = true;
  }
}

// ---- polling: one request at a time; the next is scheduled after this ends ----
async function refresh() {
  clearTimeout(timer);
  const abort = new AbortController();
  const killer = setTimeout(() => abort.abort(), REQUEST_TIMEOUT_MS);
  try {
    const res = await fetch(URL_SNAPSHOT, { cache: "no-store", signal: abort.signal });
    // fetch resolves even on 404 or 500, so the status is checked here.
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const snapshot = await res.json();
    lastSnapshot = snapshot;
    lastOkAt = Date.now();
    failingSince = null;
    renderSnapshot(snapshot);
  } catch (e) {
    if (failingSince === null) failingSince = Date.now();
    // Mark offline at once on a failure, rather than waiting for 2P.
    lastOkAt = lastOkAt === null ? null : Math.min(lastOkAt, Date.now() - OFFLINE_AFTER_MS - 1);
    console.warn("snapshot failed:", e.message || e);
  } finally {
    clearTimeout(killer);
    renderStatus();
    timer = setTimeout(refresh, PERIOD_MS);
  }
}

// Back in view: refresh now, not at the next (possibly throttled) tick.
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) refresh();
});

// Re-check the badge every second, so a page whose requests stop returning
// turns offline even between refreshes.
setInterval(renderStatus, 1000);

refresh();