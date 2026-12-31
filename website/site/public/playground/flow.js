// The flow playground: one journal of paros-consensus in wasm (the `paxos`
// bundle, class Flow), moved one message at a time by the visitor. The view
// comes from the engine; this file only draws it and sends moves.
//
// Addresses: `#moves=<words>` plays the moves of a visitor again
// (flow-view.js `encode`), and `#scene=<id>` plays a scene of flow-scenes.js
// from its start.
import { COURSE, encode, gridRows, laneName, layout, logLines, movesOf } from "./flow-view.js";
import { SCENES, sceneOf } from "./flow-scenes.js";

const ROOT = new URL("../", import.meta.url);
const PAXOS = new URL("paxos/wasm/paros_paxos.js", ROOT);
const $ = (id) => document.getElementById(id);
const SVG = "http://www.w3.org/2000/svg";

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined) node.textContent = text;
  return node;
}
function svg(tag, attrs) {
  const node = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  return node;
}
// A button with a name of its own (`label`), and a key that keeps the focus
// on it when the page draws again.
function button(text, label, title, onclick, key) {
  const b = el("button", "btn small", text);
  b.type = "button";
  b.setAttribute("aria-label", label);
  b.title = title;
  b.dataset.focus = key;
  b.onclick = onclick;
  return b;
}
function course(kind, text) {
  const a = el("a", "course", text);
  a.href = new URL(COURSE[kind], ROOT).href;
  a.title = "The course page of this role";
  return a;
}

let engine;
let flow;
let view;
let moves = [];
let refused = "";
// The scene on the page, and the index of the step that plays; null when
// the visitor moves alone.
let scene = null;
let step = 0;
// True when the visitor stopped the scene before its end.
let stopped = false;
// The role whose card is open, by its lane id.
let picked = "client";
// When each message in flight left its sender, by id, for its dot.
const born = new Map();
// The clocks of the page: whether messages land and roles tick by
// themselves, and how fast.
const auto = { deliver: false, timers: false, scale: 1, lastTick: 0 };
// The time of a message in flight, and of a beat of the clocks, at scale 1.
const TRAVEL_MS = 900;
const BEAT_MS = 1600;

function act(move, keep = true) {
  const answer = JSON.parse(flow.act(JSON.stringify(move)));
  if (answer.error) {
    refused = answer.error;
  } else {
    refused = "";
    view = answer;
    if (keep) moves.push(move);
  }
  return !answer.error;
}

function remember() {
  if (scene) {
    history.replaceState(null, "", `${location.pathname}${location.search}#scene=${scene.id}`);
    return;
  }
  const hash = moves.length ? `#moves=${encode(moves)}` : "";
  history.replaceState(null, "", location.pathname + location.search + hash);
}

function play(move) {
  const focus = document.activeElement?.dataset?.focus ?? null;
  // A move of the visitor ends the scene: from here the address keeps moves.
  endScene();
  act(move);
  remember();
  draw();
  refocus(focus);
}

// After a move the page draws again: the focus goes back to the same
// control, or to the first message, or to the list of messages.
function refocus(key) {
  if (!key) return;
  const same = document.querySelector(`[data-focus="${CSS.escape(key)}"]`);
  const near = key.startsWith("msg:") ? ".wire-list button" : key.startsWith("card:") ? "#card .card-wire button" : key.startsWith("lane:") ? "#card .lane-hands button" : null;
  const next = same ?? (near ? document.querySelector(near) : null);
  (next ?? $("card")).focus();
}

function reset(list) {
  if (flow?.free) flow.free();
  flow = new engine.Flow();
  view = JSON.parse(flow.view());
  // A new journal numbers its messages from the start again.
  born.clear();
  $("net-dots").replaceChildren();
  moves = [];
  for (const move of list) act(move);
  refused = "";
}

// ---- the scene player -------------------------------------------------------
//
// A scene plays by itself, as one animation. Each step shows its sentence,
// then makes its moves on the engine. A move that carries a message makes
// its dot fly to the receiver, then the message lands (or fades, when it is
// lost). The moves are the ones a click would make, in the same order, so
// the check of the scene holds.

// The time to read the sentence of a step, and the pause after a move, at speed 1.
const READ_MS = 1800;
const PAUSE_MS = 300;
// With reduced motion a message lands at once: only the time to read stays.
const STILL = matchMedia("(prefers-reduced-motion: reduce)").matches;
// Settle carries at most this many messages, as the engine does.
const BUDGET = 4096;
// The step that plays, and where it is: "read" (its sentence shows) or "run".
let player = null;
// The messages that fly now, by id: when they left, and whether they land.
const flying = new Map();

const carries = (move) => move.do === "deliver" || move.do === "drop" || move.do === "next";

function startScene(id) {
  reset([]);
  scene = sceneOf(id);
  step = 0;
  stopped = false;
  flying.clear();
  player = scene ? { phase: "read", since: performance.now(), wait: READ_MS, queue: [], loop: null, settle: 0, flight: null } : null;
}

// Stop keeps the scene on the page, so that Replay plays it again.
function stopScene() {
  stopped = Boolean(player);
  player = null;
  flying.clear();
}

// A move of the visitor ends the scene.
function endScene() {
  stopScene();
  scene = null;
}

// Dots of `moves` fly together; their messages land when the flight ends.
// A `next` carries the oldest message that the flight does not carry yet.
function fly(moves, now) {
  const taken = new Set(moves.filter((move) => move.do !== "next").map((move) => move.id));
  const list = moves.map((move) => {
    if (move.do !== "next") return { id: move.id, move };
    const id = view.wire.find((m) => !taken.has(m.id))?.id;
    taken.add(id);
    return { id, move: { do: "deliver", id } };
  }).filter((one) => one.id !== undefined);
  for (const one of list) flying.set(one.id, { start: now, lands: one.move.do === "deliver" });
  player.flight = { list, start: now };
}

// A wait follows the speed slider while it runs.
const waits = (p, now) => now - p.since < p.wait / auto.scale;

function playerTick(now) {
  const p = player;
  if (waits(p, now)) return;
  const pause = () => { p.since = now; p.wait = PAUSE_MS; draw(); };
  if (p.flight) {
    if (!STILL && now - p.flight.start < TRAVEL_MS / auto.scale) return;
    // The page shows what every message of the flight said.
    const said = [];
    for (const one of p.flight.list) {
      flying.delete(one.id);
      if (act(one.move)) said.push(...view.said);
    }
    view.said = said;
    p.flight = null;
    return pause();
  }
  if (p.settle > 0) {
    if (!view.wire.length) { p.settle = 0; return; }
    const all = view.wire.slice(0, p.settle).map((m) => ({ do: "deliver", id: m.id }));
    p.settle -= all.length;
    return fly(all, now);
  }
  if (p.loop) {
    if (p.loop.count >= p.loop.max || p.loop.done(view)) { p.loop = null; return; }
    p.loop.count += 1;
    act({ do: "tick" });
    if (view.wire.length) p.settle = BUDGET;
    return pause();
  }
  if (p.phase === "read") {
    const moves = scene.steps[step].moves;
    if (moves.repeat) p.loop = { ...moves, count: 0 };
    else p.queue = [...moves(view)];
    p.phase = "run";
    return;
  }
  if (p.queue.length) {
    if (carries(p.queue[0])) {
      const batch = [];
      while (p.queue.length && carries(p.queue[0])) batch.push(p.queue.shift());
      return fly(batch, now);
    }
    const move = p.queue.shift();
    if (move.do === "settle") { p.settle = BUDGET; return; }
    act(move);
    return pause();
  }
  // The step is done: the next one, or the end.
  step += 1;
  if (step >= scene.steps.length) {
    player = null;
    draw();
    return;
  }
  p.phase = "read";
  p.since = now;
  p.wait = READ_MS;
  draw();
}

function drawScene() {
  $("scene").value = scene?.id ?? "";
  $("scene-line").classList.toggle("playing", Boolean(scene));
  for (const id of ["auto-deliver", "auto-timers"]) {
    $(id).disabled = Boolean(scene);
    $(id).parentElement.title = scene ? "A scene stops the clocks of the page: its steps move the journal" : "";
  }
  if (!scene) {
    $("scene-count").textContent = "";
    $("scene-say").textContent = "Pick a scene, or move the journal yourself.";
    $("scene-next").hidden = true;
    $("scene-check").hidden = true;
    return;
  }
  const done = !player && !stopped;
  $("scene-count").textContent = done ? "The end" : `${stopped ? "Stopped at step" : "Step"} ${step + 1} of ${scene.steps.length}`;
  $("scene-say").textContent = done ? `What it shows: ${scene.shows}.` : scene.steps[step].say;
  $("scene-next").hidden = false;
  $("scene-next").textContent = player ? "■ Stop" : "↻ Replay";
  $("scene-next").classList.toggle("primary", !player);
  const check = $("scene-check");
  check.hidden = !done;
  if (done) {
    const happened = scene.check(view);
    const holds = happened && view.safe;
    check.className = `scene-check ${holds ? "holds" : "broken"}`;
    check.textContent = !view.safe
      ? "✗ One slot has two values."
      : happened ? "✓ It happened, and each slot has one value." : "✗ It did not happen: the engine and the scene disagree.";
  }
}

// ---- drawing ------------------------------------------------------------------

// The picture stands in columns on a wide screen, and in rows on a phone,
// so that a circle stays large enough to read and to click.
const tall = () => $("net").parentElement.clientWidth < 620;

function drawSafe() {
  const safe = $("safe");
  safe.className = `safe chip-status ${view.safe ? "done" : "gap"}`;
  // Only a broken rule is announced.
  if (view.safe) safe.removeAttribute("role");
  else safe.setAttribute("role", "alert");
  safe.textContent = view.safe ? "✓ One value for each slot" : "✗ One slot has two values";
  safe.title = view.safe
    ? `Each slot that a role learned has one value. ${view.log.length} slot(s) chosen.`
    : "Two roles learned two values at one slot: the safety rule of consensus is broken.";
}

// The card of a role: what it holds, and what can happen to it. The card of
// the client holds the write and the read.
function laneCard(lane) {
  const card = el("div", `lane ${lane.kind}${lane.up ? "" : " down"}${lane.leads ? " leads" : ""}${lane.spare ? " spare" : ""}${lane.partitioned ? " cut" : ""}`);
  card.dataset.lane = lane.id;
  const head = el("div", "lane-head");
  head.append(el("h2", "", lane.name[0].toUpperCase() + lane.name.slice(1)));
  if (lane.leads) head.append(el("span", "chip-status accent", "leader"));
  if (lane.spare) head.append(el("span", "chip-status", "spare"));
  if (!lane.up) head.append(el("span", "chip-status gap", "down"));
  if (lane.partitioned) head.append(el("span", "chip-status shared", "cut off"));
  card.append(head);
  const about = el("div", "aside");
  if (lane.grid) about.append(`Row ${lane.grid[0] + 1}, column ${lane.grid[1] + 1} of the grid · `);
  about.append(course(lane.kind, `what ${article(lane.kind)} does`));
  card.append(about);
  for (const line of lane.lines) card.append(el("div", "lane-line", line));
  if (lane.kind === "client") {
    card.append(clientHands());
    for (const line of view.heard) card.append(el("div", "heard", line));
    return card;
  }
  const hands = el("div", "lane-hands");
  const hand = (text, title, move) => hands.append(button(text, `${text} ${lane.name}`, title, () => play(move), `lane:${lane.id}:${text}`));
  if (lane.up) hand("Crash", `${lane.name} stops`, { do: "crash", who: lane.id });
  else hand("Restart", `${lane.name} starts again`, { do: "restart", who: lane.id });
  if (lane.partitioned) hand("Heal", `The network carries the messages of ${lane.name} again`, { do: "heal", who: lane.id });
  else hand("Cut", `The network cuts ${lane.name} from every other role`, { do: "partition", who: lane.id });
  if (lane.can_campaign) hand("Campaign", `${lane.name} asks to lead at a higher ballot`, { do: "campaign", who: lane.id });
  const spareLeft = view.lanes.some((one) => one.kind === "acceptor" && one.spare);
  if (lane.kind === "acceptor" && !lane.spare && view.leader && spareLeft) {
    hand("Replace", `The leader moves the journal to a grid without ${lane.name}, with the spare in it`, { do: "replace", dead: lane.id });
  }
  card.append(hands);
  return card;
}

const ARTICLE = { client: "the client", batcher: "a batcher", acceptor: "an acceptor", matchmaker: "a matchmaker", proxy: "a proxy leader", replica: "a replica", unbatcher: "an unbatcher" };
const article = (kind) => ARTICLE[kind] ?? kind;

// The write and the read of the client.
function clientHands() {
  const box = el("div", "client-hands");
  const form = el("form", "inline");
  const input = el("input");
  Object.assign(input, { id: "value", type: "text", maxLength: 32, value: lastValue, autocomplete: "off" });
  input.setAttribute("aria-label", "The value to write");
  input.oninput = () => { lastValue = input.value; };
  const write = el("button", "btn", "✎ Write");
  write.type = "submit";
  write.dataset.focus = "client:write";
  form.append(input, write);
  form.onsubmit = (event) => {
    event.preventDefault();
    play({ do: "write", value: input.value.trim() || "x" });
  };
  const read = el("div", "inline");
  const select = el("select");
  select.id = "replica";
  select.setAttribute("aria-label", "The replica that reads");
  const replicas = view.lanes.filter((lane) => lane.kind === "replica");
  select.append(...replicas.map((lane) => {
    const option = el("option", "", lane.up ? `at ${lane.name}` : `at ${lane.name} (down)`);
    option.value = lane.id.slice(1);
    option.disabled = !lane.up;
    return option;
  }));
  const up = [...select.options].find((o) => o.value === lastReplica && !o.disabled) ?? [...select.options].find((o) => !o.disabled);
  if (up) select.value = up.value;
  select.onchange = () => { lastReplica = select.value; };
  const go = el("button", "btn", "Read");
  go.type = "button";
  go.id = "read";
  go.dataset.focus = "client:read";
  go.disabled = !up;
  go.onclick = () => play({ do: "read", replica: Number(select.value) });
  const how = course("read", "how a read works");
  read.append(select, go, how);
  box.append(form, read);
  return box;
}
let lastValue = "hello";
let lastReplica = "0";

// The roles as circles, in the order of a write, and each message in
// flight as a dot on its way from its sender to its receiver. The circles
// stay from one draw to the next, so a role that changes its place in the
// grid moves there. A click on a circle opens its card; a click on a dot
// makes the message land.
function drawNet() {
  const vertical = tall();
  const { at, wide, high, heads } = layout(view, vertical);
  const picture = $("net");
  picture.classList.toggle("vertical", vertical);
  picture.setAttribute("viewBox", `0 0 ${wide} ${high}`);
  $("net-heads").replaceChildren(...heads.map((head) => {
    const t = svg("text", { x: head.x, y: head.y, class: `group-label${vertical ? " start" : ""}` });
    t.textContent = head.title;
    return t;
  }));
  // A frame around the acceptors of the grid: a replacement moves the
  // spare into it.
  const inGrid = view.lanes.filter((lane) => lane.grid).map((lane) => at.get(lane.id));
  const outline = $("net-grid");
  if (inGrid.length) {
    const xs = inGrid.map((p) => p.x);
    const ys = inGrid.map((p) => p.y);
    const pad = 28;
    outline.setAttribute("x", Math.min(...xs) - pad);
    outline.setAttribute("y", Math.min(...ys) - pad);
    outline.setAttribute("width", Math.max(...xs) - Math.min(...xs) + 2 * pad);
    outline.setAttribute("height", Math.max(...ys) - Math.min(...ys) + 2 * pad + 10);
  }
  outline.style.display = inGrid.length ? "" : "none";
  const roles = $("net-roles");
  const kept = new Set();
  for (const lane of view.lanes) {
    const p = at.get(lane.id);
    kept.add(lane.id);
    let g = roles.querySelector(`[data-lane="${lane.id}"]`);
    if (!g) {
      g = svg("g", { "data-lane": lane.id, tabindex: "0", role: "button" });
      g.append(svg("circle", { r: 20 }), svg("text", { class: "id", dy: "0.35em", "aria-hidden": "true" }), svg("text", { class: "name", y: 34, "aria-hidden": "true" }), svg("title", {}));
      const open = () => pick(lane.id);
      g.addEventListener("click", open);
      g.addEventListener("keydown", (event) => {
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        open();
      });
      roles.append(g);
    }
    g.setAttribute("class", `role ${lane.kind}${lane.up ? "" : " down"}${lane.leads ? " leads" : ""}${lane.spare ? " spare" : ""}${lane.partitioned ? " cut" : ""}${picked === lane.id ? " picked" : ""}`);
    g.style.transform = `translate(${p.x}px, ${p.y}px)`;
    g.children[1].textContent = !lane.up ? "✕" : lane.kind === "client" ? "C" : lane.id;
    g.children[2].textContent = lane.leads ? "leads" : lane.spare ? "spare" : lane.partitioned ? "cut" : "";
    g.children[3].textContent = `${lane.name}: open its card`;
    g.setAttribute("aria-label", `${lane.name}${lane.leads ? ", leads" : ""}${lane.spare ? ", spare" : ""}${lane.up ? "" : ", down"}${lane.partitioned ? ", cut off" : ""}: open its card`);
    g.setAttribute("aria-pressed", String(picked === lane.id));
  }
  for (const g of [...roles.children]) if (!kept.has(g.dataset.lane)) g.remove();
  // A dotted line for the way of each message, and its kind once for each way.
  const ways = new Map();
  for (const message of view.wire) {
    const key = `${message.from}>${message.to}`;
    const one = ways.get(key) ?? { from: message.from, to: message.to, kinds: new Map() };
    one.kinds.set(message.kind, (one.kinds.get(message.kind) ?? 0) + 1);
    ways.set(key, one);
  }
  $("net-ways").replaceChildren(...[...ways.values()].flatMap((way) => {
    const a = at.get(way.from);
    const b = at.get(way.to);
    if (!a || !b) return [];
    const line = svg("line", { x1: a.x, y1: a.y, x2: b.x, y2: b.y, class: "way" });
    if (ways.size > 6) return [line];
    const label = svg("text", { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 - 8, class: "way-label" });
    label.textContent = [...way.kinds].map(([kind, n]) => (n > 1 ? `${kind} ×${n}` : kind)).join(", ");
    return [line, label];
  }));
  // A dot for each message; the frame loop moves them.
  const dots = $("net-dots");
  const live = new Set(view.wire.map((m) => m.id));
  for (const id of [...born.keys()]) if (!live.has(id)) born.delete(id);
  for (const c of [...dots.children]) if (!live.has(Number(c.dataset.id))) c.remove();
  const now = performance.now();
  for (const message of view.wire) {
    if (!born.has(message.id)) born.set(message.id, now);
    if (dots.querySelector(`[data-id="${message.id}"]`)) continue;
    const dot = svg("circle", { r: 6, class: "msg", "data-id": message.id });
    const title = svg("title", {});
    title.textContent = `${message.kind}: ${laneName(view, message.from)} to ${laneName(view, message.to)}. Click: it lands.`;
    dot.append(title);
    dot.addEventListener("click", () => play({ do: "deliver", id: message.id }));
    dots.append(dot);
  }
  placed = at;
  moveDots(now);
}
let placed = new Map();

// Opens the card of a role. When the card stands under the picture (a
// phone), the page shows it.
function pick(id) {
  picked = id;
  drawCard();
  drawNet();
  const card = $("card");
  if (card.getBoundingClientRect().top > window.innerHeight * 0.6) card.scrollIntoView({ block: "nearest", behavior: "smooth" });
}

// Each dot stands on the way from its sender to its receiver. A dot waits
// half way unless messages land by themselves.
function moveDots(now) {
  const travel = TRAVEL_MS / auto.scale;
  view.wire.forEach((message, i) => {
    const dot = $("net-dots").querySelector(`[data-id="${message.id}"]`);
    const from = placed.get(message.from);
    const to = placed.get(message.to);
    if (!dot || !from || !to) return;
    const flight = flying.get(message.id);
    const waited = Math.min(0.5, (now - (born.get(message.id) ?? now)) / travel);
    // A dot that flies in a scene goes on to its receiver, or stops half way
    // and fades when it is lost; another one waits half way.
    const t0 = flight && Math.min(0.5, (flight.start - (born.get(message.id) ?? flight.start)) / travel);
    const t = flight
      ? t0 + ((flight.lands ? 1 : 0.5) - t0) * Math.min(1, (now - flight.start) / travel)
      : auto.deliver && !scene ? Math.min(1, (now - (born.get(message.id) ?? now)) / travel) : waited;
    dot.classList.toggle("lost", Boolean(flight && !flight.lands));
    // A dot goes from the rim of one circle to the rim of the other, and
    // messages on the same way do not hide each other.
    const dx = to.x - from.x;
    const dy = to.y - from.y;
    const length = Math.hypot(dx, dy) || 1;
    const rim = 27 / length;
    const along = rim + (1 - 2 * rim) * t;
    const off = ((i % 5) - 2) * 3;
    dot.setAttribute("cx", from.x + dx * along - (dy / length) * off);
    dot.setAttribute("cy", from.y + dy * along + (dx / length) * off);
  });
}

// The clocks of the page. With "messages land by themselves", the oldest
// dot that reached its receiver lands; with "clocks run by themselves",
// every role ticks at each beat. A scene stops both: its steps move the
// journal.
function frame(now) {
  requestAnimationFrame(frame);
  if (view && scene && player) {
    playerTick(now);
    moveDots(now);
  } else if (view && !scene) {
    const travel = TRAVEL_MS / auto.scale;
    const ready = auto.deliver && view.wire.find((m) => now - (born.get(m.id) ?? now) >= travel);
    if (ready) step1({ do: "deliver", id: ready.id });
    else if (auto.timers && now - auto.lastTick >= BEAT_MS / auto.scale) {
      auto.lastTick = now;
      step1({ do: "tick" });
    }
    moveDots(now);
  }
}

// A move of the clocks of the page: kept like a move of the visitor, drawn
// without moving the focus.
function step1(move) {
  const focus = document.activeElement?.dataset?.focus ?? null;
  act(move);
  rememberSoon();
  draw();
  refocus(focus);
}

// The address of the clocks of the page: at most once a second, because a
// browser refuses many changes of the address in a short time.
let written = 0;
let later = null;
function rememberSoon() {
  const wait = 1000 - (performance.now() - written);
  if (wait <= 0) {
    written = performance.now();
    remember();
  } else if (!later) {
    later = setTimeout(() => { later = null; written = performance.now(); remember(); }, wait);
  }
}

// The card of the picked role: what it holds, its buttons, and the
// messages that go to it or come from it.
function drawCard() {
  const lane = view.lanes.find((one) => one.id === picked) ?? view.lanes[0];
  const box = $("card");
  const active = document.activeElement;
  // A visitor who types in the card keeps the field: the clocks of the page
  // draw again often.
  if (box.contains(active) && (active.tagName === "INPUT" || active.tagName === "SELECT")) return;
  const card = laneCard(lane);
  const mine = view.wire.filter((m) => m.to === lane.id || m.from === lane.id);
  const list = el("ul", "card-wire");
  for (const message of mine) {
    const li = el("li");
    const way = message.to === lane.id ? `from ${laneName(view, message.from)}` : `to ${laneName(view, message.to)}`;
    const text = el("div", "what");
    text.append(el("b", "", message.kind), ` ${way}`);
    li.append(text, el("div", "aside summary", message.summary));
    const what = `${message.kind} ${way}`;
    const hands = el("div", "lane-hands");
    hands.append(button("Deliver", `Deliver ${what}`, "It lands now", () => play({ do: "deliver", id: message.id }), `card:${message.id}:Deliver`));
    hands.append(button("Drop", `Drop ${what}`, "The network loses it", () => play({ do: "drop", id: message.id }), `card:${message.id}:Drop`));
    li.append(hands);
    list.append(li);
  }
  const note = el("div", "label", `Messages · ${mine.length}`);
  box.replaceChildren(card, note, list);
}

// The grids that the matchmakers hold, newest ballot first: what a new
// leader learns before its phase 1.
function drawGrids() {
  const grids = gridRows(view);
  $("grids-body").replaceChildren(...grids.map((grid) => {
    const tr = el("tr");
    const rows = el("td");
    for (const row of grid.rows) rows.append(el("div", "", row.join(" · ")));
    tr.append(el("td", "", grid.ballot), rows, el("td", "", grid.kind === "reconfiguration" ? "the leader moves to a new grid" : "a candidate registers the grid it stores"), el("td", "aside", grid.at.join(", ")));
    return tr;
  }));
  $("fold-grids").textContent = `· ${grids.length} grid(s)`;
}

// The messages in flight, oldest first, with buttons.
function drawWire() {
  const list = $("wire");
  list.replaceChildren(...view.wire.map((message) => {
    const li = el("li");
    li.dataset.id = message.id;
    li.append(el("span", "kind", message.kind));
    li.append(el("span", "path", `${laneName(view, message.from)} → ${laneName(view, message.to)}`));
    const facts = [message.ballot && `ballot ${message.ballot}`, message.slot !== null && message.slot !== undefined && `slot ${message.slot}`].filter(Boolean);
    if (facts.length) li.append(el("span", "aside", facts.join(", ")));
    li.append(el("span", "summary", message.summary));
    const what = `${message.kind} from ${laneName(view, message.from)} to ${laneName(view, message.to)}`;
    li.append(button("Deliver", `Deliver ${what}`, "It lands now", () => play({ do: "deliver", id: message.id }), `msg:${message.id}:Deliver`));
    li.append(button("Drop", `Drop ${what}`, "The network loses it", () => play({ do: "drop", id: message.id }), `msg:${message.id}:Drop`));
    return li;
  }));
  const n = view.wire.length;
  $("wire-count").textContent = n ? `${n} in flight` : "nothing in flight";
  $("fold-wire").textContent = `· ${n} message(s), oldest first`;
}

// The log, one chip for each slot: its value, and who learned it.
function drawLog() {
  const lines = logLines(view);
  $("log").replaceChildren(...(lines.length ? lines.map((line) => {
    const chip = el("span", `slot${line.two ? " two" : ""}`);
    chip.append(el("b", "", String(line.slot)));
    for (const v of line.values) chip.append(el("span", "value", v.value), el("span", "by", v.by.join(", ")));
    return chip;
  }) : [el("span", "aside", "No slot is chosen yet.")]));
}

function drawSaid() {
  $("said").replaceChildren(...view.said.map((line) => el("li", "", line)));
  $("last").textContent = view.said.at(-1) ?? "";
  $("fold-said").textContent = `· ${view.said.length} line(s) of the last move`;
  $("refused").textContent = refused ? `Refused: ${refused}.` : "";
  $("count").textContent = `${moves.length} move(s)`;
}

function draw() {
  drawScene();
  drawSafe();
  drawNet();
  drawCard();
  drawGrids();
  drawWire();
  drawLog();
  drawSaid();
  $("next").disabled = view.wire.length === 0;
  $("settle").disabled = view.wire.length === 0;
  $("undo").disabled = moves.length === 0;
}

// ---- the page -----------------------------------------------------------------

function wire() {
  $("next").onclick = () => play({ do: "next" });
  $("settle").onclick = () => play({ do: "settle" });
  $("tick").onclick = () => play({ do: "tick" });
  $("undo").onclick = () => {
    endScene();
    const kept = moves.slice(0, -1);
    reset(kept);
    remember();
    draw();
  };
  $("scene").replaceChildren(el("option", "", "Pick a scene…"), ...SCENES.map((one) => {
    const option = el("option", "", one.title);
    option.value = one.id;
    return option;
  }));
  $("scene").options[0].value = "";
  $("scene").onchange = () => {
    if ($("scene").value) startScene($("scene").value);
    else { endScene(); reset([]); }
    remember();
    draw();
  };
  // While a scene plays the button stops it; at its end it plays it again.
  $("scene-next").onclick = () => {
    if (player) stopScene();
    else startScene(scene.id);
    remember();
    draw();
  };
  $("auto-deliver").onchange = () => { auto.deliver = $("auto-deliver").checked; };
  $("auto-timers").onchange = () => { auto.timers = $("auto-timers").checked; auto.lastTick = performance.now(); };
  $("scale").oninput = () => {
    auto.scale = Number($("scale").value);
    $("scale-out").textContent = `${auto.scale}×`;
  };
  $("reset").onclick = () => {
    endScene();
    reset([]);
    remember();
    draw();
  };
}

async function main() {
  try {
    const module = await import(PAXOS.href);
    await module.default();
    engine = module;
  } catch (error) {
    console.warn("paros-consensus in wasm did not load", error);
    $("no-wasm").hidden = false;
    return;
  }
  const named = new URLSearchParams(location.hash.slice(1));
  if (sceneOf(named.get("scene"))) startScene(named.get("scene"));
  else reset(movesOf(location.hash));
  $("app").hidden = false;
  wire();
  draw();
  // The picture turns from columns to rows when the page gets narrow.
  let wasTall = tall();
  new ResizeObserver(() => { if (tall() !== wasTall) { wasTall = tall(); drawNet(); } }).observe($("net").parentElement);
  requestAnimationFrame(frame);
}

main();
