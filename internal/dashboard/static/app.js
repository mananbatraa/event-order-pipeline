"use strict";

const STATUSES = ["PENDING", "RESERVED", "PAID", "COMPLETED", "COMPENSATING", "CANCELLED"];
const SKUS = ["SKU-KEYBOARD", "SKU-MOUSE", "SKU-MONITOR", "SKU-LAPTOP", "SKU-HEADSET"];
const $ = (sel) => document.querySelector(sel);
let selected = null;
let traceUI = "";

function el(tag, attrs = {}, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") e.className = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v);
  }
  for (const c of children) e.append(c instanceof Node ? c : document.createTextNode(c ?? ""));
  return e;
}

const money = (cents, cur) => new Intl.NumberFormat(undefined, { style: "currency", currency: cur || "USD" }).format(cents / 100);
const ago = (iso) => {
  const s = Math.max(0, Math.round((Date.now() - new Date(iso)) / 1000));
  return s < 60 ? `${s}s ago` : s < 3600 ? `${Math.round(s / 60)}m ago` : new Date(iso).toLocaleString();
};
const pill = (s) => el("span", { class: `pill s-${s}` }, s);

async function api(path, opts = {}) {
  const res = await fetch(path, { headers: { "Content-Type": "application/json" }, ...opts });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error ? `${body.error}${body.details ? ": " + body.details.join("; ") : ""}` : res.statusText);
  return body;
}

function toast(msg) { $("#toast").textContent = msg; }

async function refreshStats() {
  const s = await api("/api/stats");
  const box = $("#stats");
  box.replaceChildren(
    ...STATUSES.map((st) => el("div", { class: "stat" }, el("div", { class: `n s-${st}` }, String(s.orders_by_status?.[st] ?? "–")), el("div", { class: "l" }, st))),
    el("div", { class: "stat" }, el("div", { class: "n s-pending" }, String(s.dead_letters?.pending ?? 0)), el("div", { class: "l" }, "DLQ pending")),
  );
}

async function refreshOrders() {
  const st = $("#status-filter").value;
  const { orders } = await api("/api/orders" + (st ? `?status=${st}` : ""));
  $("#orders").replaceChildren(...orders.map((o) => el("tr", {
    class: "clickable" + (o.id === selected ? " selected" : ""),
    onclick: () => { selected = o.id; refreshDetail(); refreshOrders(); },
  },
    el("td", {}, el("code", {}, o.id.slice(0, 8))),
    el("td", {}, pill(o.status)),
    el("td", { class: "num" }, money(o.total_cents, o.currency)),
    el("td", {}, o.ship_country),
    el("td", { class: "muted" }, ago(o.updated_at)),
  )));
  if (!orders.length) $("#orders").append(el("tr", {}, el("td", { colspan: "5", class: "muted" }, "No orders yet. Use the Simulate buttons.")));
}

async function refreshDetail() {
  if (!selected) return;
  const o = await api(`/api/orders/${selected}`);
  const panel = $("#detail");
  panel.replaceChildren(
    el("div", { class: "panel-head" }, el("h2", {}, "Order timeline"), pill(o.status),
      ...(["PENDING", "RESERVED", "PAID"].includes(o.status)
        ? [el("button", { class: "danger", title: "Stop the saga and compensate every step it took", onclick: () => cancelOrder(o.id) }, "Cancel order")]
        : [])),
    el("dl", { class: "kv" },
      el("dt", {}, "Order"), el("dd", {}, el("code", {}, o.id)),
      el("dt", {}, "Customer"), el("dd", {}, o.customer_id),
      el("dt", {}, "Items"), el("dd", {}, o.items.map((i) => `${i.quantity}× ${i.sku}`).join(", ")),
      el("dt", {}, "Total"), el("dd", {}, money(o.total_cents, o.currency)),
      ...(o.failure_reason ? [el("dt", {}, "Reason"), el("dd", {}, o.failure_reason)] : []),
      ...(o.pending_compensations.length ? [el("dt", {}, "Awaiting"), el("dd", {}, o.pending_compensations.join(", "))] : []),
      ...(o.deadline_at ? [el("dt", {}, "Deadline"), el("dd", {}, new Date(o.deadline_at).toLocaleTimeString())] : []),
      ...(o.timeouts ? [el("dt", {}, "Timeouts"), el("dd", {}, String(o.timeouts))] : []),
      ...(o.trace_id ? [el("dt", {}, "Trace"), el("dd", {}, traceUI
        ? el("a", { href: `${traceUI}/trace/${o.trace_id}`, target: "_blank", rel: "noopener" }, o.trace_id.slice(0, 16) + "…")
        : el("code", {}, o.trace_id))] : []),
    ),
    el("ol", { class: "timeline" }, ...(o.history || []).map((h) => {
      const ignored = (h.detail || "").startsWith("ignored:");
      return el("li", { class: ignored ? "ignored" : "" },
        el("div", { class: "ev" }, h.event_type, " → ", pill(h.to_status)),
        el("div", { class: "muted" }, new Date(h.at).toLocaleTimeString(), h.detail ? ` · ${h.detail}` : ""));
    })),
  );
}

const dur = (sec) => sec < 60 ? `${Math.round(sec)}s` : sec < 3600 ? `${Math.floor(sec / 60)}m ${Math.round(sec % 60)}s` : `${(sec / 3600).toFixed(1)}h`;
const WHY = {
  overdue: (o) => `deadline passed ${dur(o.overdue_seconds)} ago`,
  timed_out: (o) => `timed out ${o.timeouts}×, compensating`,
  no_progress: () => "no progress",
};

async function cancelOrder(id) {
  try {
    const o = await api(`/api/orders/${id}/cancel`, { method: "POST", body: JSON.stringify({ reason: "cancelled from the dashboard" }) });
    toast(`Order ${id.slice(0, 8)} is ${o.status === "COMPENSATING" ? "being cancelled" : o.status.toLowerCase()}.`);
  } catch (e) { toast(`Could not cancel ${id.slice(0, 8)}: ${e.message}`); }
  refreshAll();
}

async function resolveDeadLetter(id, what) {
  try { await api(`/api/dlq/${id}/${what}`, { method: "POST" }); toast(`Dead letter #${id} ${what === "replay" ? "replayed" : "discarded"}.`); }
  catch (e) { toast(`Could not ${what} #${id}: ${e.message}`); }
  refreshAll();
}

async function refreshStuck() {
  const { orders } = await api("/api/stuck?min_age=30s&limit=20");
  $("#stuck").replaceChildren(...orders.map((o) => el("tr", {
    class: "clickable" + (o.id === selected ? " selected" : ""),
    onclick: (ev) => { if (ev.target.closest("button")) return; selected = o.id; refreshDetail(); refreshStuck(); },
  },
    el("td", {}, el("code", {}, o.id.slice(0, 8))),
    el("td", {}, pill(o.status)),
    el("td", { class: o.stuck_reason === "overdue" ? "err" : "" }, (WHY[o.stuck_reason] || (() => o.stuck_reason))(o)),
    el("td", { class: "num" }, dur(o.stuck_for_seconds)),
    el("td", {}, o.dead_letters.length
      ? el("span", { class: "controls" }, ...o.dead_letters.map((d) => el("button", {
        class: "primary", title: `${d.original_subject}: ${d.error}`, onclick: () => resolveDeadLetter(d.id, "replay"),
      }, `Replay #${d.id} (${d.consumer})`)))
      : el("span", { class: "muted" }, o.pending_compensations.length ? `awaiting ${o.pending_compensations.join(", ")}` : "—")),
  )));
  if (!orders.length) $("#stuck").append(el("tr", {}, el("td", { colspan: "5", class: "muted" }, "Nothing stuck.")));
}

async function refreshDLQ() {
  const st = $("#dlq-filter").value;
  const { dead_letters: rows } = await api("/api/dlq" + (st ? `?status=${st}` : "?status="));
  const act = (id, what) => () => resolveDeadLetter(id, what);
  $("#dlq").replaceChildren(...rows.map((d) => el("tr", {},
    el("td", { class: "num" }, String(d.id)),
    el("td", {}, d.consumer),
    el("td", {}, el("code", {}, d.original_subject)),
    el("td", { class: "num" }, String(d.attempts)),
    el("td", { class: "err" }, d.error),
    el("td", {}, pill(d.status)),
    el("td", {}, d.status === "pending"
      ? el("span", { class: "controls" }, el("button", { class: "primary", onclick: act(d.id, "replay") }, "Replay"), el("button", { onclick: act(d.id, "discard") }, "Discard"))
      : ""),
  )));
  if (!rows.length) $("#dlq").append(el("tr", {}, el("td", { colspan: "7", class: "muted" }, "Nothing here.")));
}

function randomItems() {
  const n = 1 + Math.floor(Math.random() * 3);
  return [...SKUS].sort(() => Math.random() - 0.5).slice(0, n)
    .map((sku) => ({ sku, quantity: 1 + Math.floor(Math.random() * 3), unit_price_cents: 500 + Math.floor(Math.random() * 20000) }));
}

function scenario(name) {
  const base = { customer_id: `cust-${Math.floor(Math.random() * 1000)}`, currency: "USD", ship_country: "US", payment_token: "tok_visa", items: randomItems() };
  switch (name) {
    case "declined": return { ...base, payment_token: "tok_declined" };
    case "stock": return { ...base, items: [{ sku: "SKU-RARE", quantity: 5, unit_price_cents: 999 }] };
    case "shipping": return { ...base, ship_country: "AQ" };
    case "gateway": return { ...base, payment_token: "tok_gateway_down" };
    default: return base;
  }
}

async function place(name) {
  try {
    if (name === "burst") {
      const kinds = ["happy", "happy", "happy", "declined", "shipping", "stock"];
      await Promise.all(Array.from({ length: 20 }, () => api("/api/orders", { method: "POST", body: JSON.stringify(scenario(kinds[Math.floor(Math.random() * kinds.length)])) })));
      toast("Placed 20 orders.");
      return refreshAll();
    }
    const o = await api("/api/orders", { method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() }, body: JSON.stringify(scenario(name)) });
    selected = o.id;
    toast(`Placed order ${o.id.slice(0, 8)}.`);
  } catch (e) { toast(`Order failed: ${e.message}`); }
  refreshAll();
}

async function refreshAll() {
  try {
    await Promise.all([refreshStats(), refreshStuck(), refreshOrders(), refreshDLQ(), refreshDetail(), refreshBreaker()]);
    $("#conn").textContent = "live"; $("#conn").className = "pill s-COMPLETED";
  } catch (e) {
    $("#conn").textContent = "disconnected"; $("#conn").className = "pill s-CANCELLED";
  }
}

const BREAKER = {
  closed: ["Gateway healthy", "s-COMPLETED"],
  half_open: ["Gateway breaker half-open: one charge at a time", "s-COMPENSATING"],
  open: ["Gateway breaker open: charges on hold", "s-CANCELLED"],
};

// Shows whether payment messages flow or wait for the gateway to recover.
async function refreshBreaker() {
  const pill = $("#breaker");
  let known;
  try { known = BREAKER[(await api("/api/chaos/payment")).breaker]; } catch { /* payment service down: hide it */ }
  pill.hidden = !known;
  if (known) [pill.textContent, pill.className] = [known[0], `pill ${known[1]}`];
}

async function initChaos() {
  const input = $("#failure"), out = $("#failure-out");
  try { const g = await api("/api/chaos/payment"); input.value = g.failure_rate; } catch { input.disabled = true; }
  out.textContent = `${Math.round(input.value * 100)}%`;
  input.addEventListener("input", () => { out.textContent = `${Math.round(input.value * 100)}%`; });
  input.addEventListener("change", async () => {
    try { await api("/api/chaos/payment", { method: "PUT", body: JSON.stringify({ failure_rate: Number(input.value) }) }); toast(`Gateway failure rate set to ${out.textContent}.`); }
    catch (e) { toast(`Could not change failure rate: ${e.message}`); }
  });
}

for (const s of STATUSES) $("#status-filter").append(el("option", { value: s }, s));
$("#status-filter").addEventListener("change", refreshOrders);
$("#dlq-filter").addEventListener("change", refreshDLQ);
document.querySelectorAll("[data-scenario]").forEach((b) => b.addEventListener("click", () => place(b.dataset.scenario)));
initChaos();
api("/api/config").then((c) => { traceUI = c.trace_ui_url || ""; }).catch(() => {});
refreshAll();
setInterval(refreshAll, 2000);
