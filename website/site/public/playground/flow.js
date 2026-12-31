// The flow playground: one journal of paros-consensus in wasm (the `paxos`
// bundle, class Flow), moved one message at a time by the visitor. The view
// comes from the engine; this file only draws it and sends moves.
//
// Addresses: `#moves=<words>` plays the moves of a visitor again
// (flow-view.js `encode`), and `#scene=<id>&step=<n>` plays the first n steps
// of a scene (flow-scenes.js).
import { COURSE, NET, encode, gridRows, grouped, laneName, layout, logLines, movesOf, netHeight } from "./flow-view.js";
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
// The scene that plays, and the count of its steps done; null when the
// visitor moves alone.
let scene = null;
let step = 0;
// The role whose card is open, by its lane id.
let picked = "n1";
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
    history.replaceState(null, "", `${location.pathname}${location.search}#scene=${scene.id}&step=${step}`);
    return;
  }
  const hash = moves.length ? `#moves=${encode(moves)}` : "";
  history.replaceState(null, "", location.pathname + location.search + hash);
}

function play(move) {
  const focus = document.activeElement?.dataset?.focus ?? null;
  // A move of the visitor ends the scene: from here the address keeps moves.
  scene = null;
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
  const next = same ?? (key.startsWith("msg:") ? document.querySelector(".wire-list button") : null);
  (next ?? $("wire-count")).focus();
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

// One step of the scene: its moves, made on the view of this time. The page
// shows what every move of the step said, not only the last one.
function runStep(one) {
  const said = [];
  const make = (move) => {
    if (act(move)) said.push(...view.said);
  };
  const loop = one.moves;
  if (loop.repeat) {
    for (let i = 0; i < loop.max && !loop.done(view); i++) {
      make({ do: "tick" });
      if (view.wire.length) make({ do: "settle" });
    }
  } else {
    for (const move of one.moves(view)) make(move);
  }
  view.said = said;
}

function startScene(id, steps) {
  reset([]);
  scene = sceneOf(id);
  step = 0;
  while (scene && step < Math.min(steps, scene.steps.length)) runStep(scene.steps[step++]);
}

function drawScene() {
  const box = $("scene-box");
  box.hidden = !scene;
  $("scene").value = scene?.id ?? "";
  if (!scene) return;
  const done = step >= scene.steps.length;
  $("scene-count").textContent = done ? "The end" : `Step ${step + 1} of ${scene.steps.length}`;
  $("scene-say").textContent = done ? `What it shows: ${scene.shows}.` : scene.steps[step].say;
  $("scene-next").hidden = done;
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

function drawSafe() {
  const safe = $("safe");
  safe.className = `safe ${view.safe ? "holds" : "broken"}`;
  // Only a broken rule is announced.
  if (view.safe) safe.removeAttribute("role");
  else safe.setAttribute("role", "alert");
  safe.textContent = view.safe
    ? `One value for each slot: holds. ${view.log.length} slot(s) chosen.`
    : "One value for each slot: BROKEN. Two roles learned two values at one slot.";
}

function laneCard(lane) {
  const card = el("div", `lane ${lane.kind}${lane.up ? "" : " down"}${lane.leads ? " leads" : ""}${lane.spare ? " spare" : ""}${lane.partitioned ? " cut" : ""}`);
  card.dataset.lane = lane.id;
  const head = el("div", "lane-head");
  head.append(course(lane.kind, lane.name));
  if (lane.leads) head.append(el("span", "chip-status accent", "leader"));
  if (lane.grid) head.append(el("span", "aside", `row ${lane.grid[0] + 1}, column ${lane.grid[1] + 1}`));
  if (lane.partitioned) head.append(el("span", "chip-status shared", "cut off"));
  card.append(head);
  for (const line of lane.lines) card.append(el("div", "lane-line", line));
  if (lane.kind === "client") {
    for (const line of view.heard) card.append(el("div", "heard", line));
    return card;
  }
  const hands = el("div", "lane-hands");
  const hand = (text, title, move) => hands.append(button(text, `${text} ${lane.name}`, title, () => play(move), `lane:${lane.id}:${text}`));
  if (lane.up) hand("Crash", `${lane.name} stops`, { do: "crash", who: lane.id });
  else hand("Restart", `${lane.name} starts again`, { do: "restart", who: lane.id });
  if (lane.kind !== "client") {
    if (lane.partitioned) hand("Heal", `The network carries the messages of ${lane.name} again`, { do: "heal", who: lane.id });
    else hand("Cut", `The network cuts ${lane.name} from every other role`, { do: "partition", who: lane.id });
  }
  if (lane.can_campaign) hand("Campaign", `${lane.name} asks to lead at a higher ballot`, { do: "campaign", who: lane.id });
  const spareLeft = view.lanes.some((one) => one.kind === "acceptor" && one.spare);
  if (lane.kind === "acceptor" && !lane.spare && view.leader && spareLeft) {
    hand("Replace", `The leader moves the journal to a grid without ${lane.name}, with the spare in it`, { do: "replace", dead: lane.id });
  }
  card.append(hands);
  return card;
}

function drawLanes() {
  const box = $("lanes");
  box.replaceChildren();
  for (const group of grouped(view)) {
    const g = el("section", `group ${group.kind}`);
    const title = el("h3", "label");
    title.append(course(group.kind, group.title));
    g.append(title);
    const list = el("div", group.kind === "acceptor" ? "lanes grid" : "lanes");
    for (const lane of group.lanes) list.append(laneCard(lane));
    g.append(list);
    box.append(g);
  }
}

// The roles as circles, in the columns of a write, and each message in
// flight as a dot on its way from its sender to its receiver. The circles
// stay from one draw to the next, so a role that changes its place in the
// grid moves there. A click on a circle opens its card; a click on a dot
// makes the message land.
function drawNet() {
  const at = layout(view);
  const picture = $("net");
  picture.setAttribute("viewBox", `0 0 ${NET.wide} ${netHeight(at)}`);
  const step = NET.wide / grouped(view).length;
  const heads = $("net-heads");
  heads.replaceChildren(...grouped(view).map((group, i) => {
    const t = svg("text", { x: step * (i + 0.5), y: 16, class: "group-label" });
    t.textContent = group.title;
    return t;
  }));
  // A frame around the acceptors of the grid: a replacement moves the
  // spare into it.
  const inGrid = view.lanes.filter((lane) => lane.grid).map((lane) => at.get(lane.id));
  const outline = $("net-grid");
  if (inGrid.length) {
    const xs = inGrid.map((p) => p.x);
    const ys = inGrid.map((p) => p.y);
    const pad = NET.r + 8;
    outline.setAttribute("x", Math.min(...xs) - pad);
    outline.setAttribute("y", Math.min(...ys) - pad);
    outline.setAttribute("width", Math.max(...xs) - Math.min(...xs) + 2 * pad);
    outline.setAttribute("height", Math.max(...ys) - Math.min(...ys) + 2 * pad + 12);
  }
  outline.style.display = inGrid.length ? "" : "none";
  const roles = $("net-roles");
  const kept = new Set();
  for (const lane of view.lanes) {
    const p = at.get(lane.id);
    kept.add(lane.id);
    let g = roles.querySelector(`[data-lane="${lane.id}"]`);
    if (!g) {
      g = svg("g", { "data-lane": lane.id });
      g.append(svg("circle", { r: NET.r }), svg("text", { class: "id", dy: "0.35em" }), svg("text", { class: "name", y: NET.r + 14 }), svg("title", {}));
      g.addEventListener("click", () => { picked = lane.id; drawCard(); drawNet(); });
      roles.append(g);
    }
    g.setAttribute("class", `role ${lane.kind}${lane.up ? "" : " down"}${lane.leads ? " leads" : ""}${lane.spare ? " spare" : ""}${lane.partitioned ? " cut" : ""}${picked === lane.id ? " picked" : ""}`);
    g.style.transform = `translate(${p.x}px, ${p.y}px)`;
    g.children[1].textContent = !lane.up ? "✕" : lane.kind === "client" ? "C" : lane.id;
    g.children[2].textContent = lane.leads ? "leader" : lane.spare ? "spare" : lane.partitioned ? "cut off" : "";
    g.children[3].textContent = `${lane.name}: open its card`;
  }
  for (const g of [...roles.children]) if (!kept.has(g.dataset.lane)) g.remove();
  // A dot for each message; the frame loop moves them.
  const dots = $("net-dots");
  const live = new Set(view.wire.map((m) => m.id));
  for (const id of [...born.keys()]) if (!live.has(id)) born.delete(id);
  for (const c of [...dots.children]) if (!live.has(Number(c.dataset.id))) c.remove();
  const now = performance.now();
  for (const message of view.wire) {
    if (!born.has(message.id)) born.set(message.id, now);
    if (dots.querySelector(`[data-id="${message.id}"]`)) continue;
    const dot = svg("circle", { r: 6, class: `msg ${message.kind.split(" ")[0].toLowerCase()}`, "data-id": message.id });
    const title = svg("title", {});
    title.textContent = `${message.kind}: ${laneName(view, message.from)} to ${laneName(view, message.to)}. Click: it lands.`;
    dot.append(title);
    dot.addEventListener("click", () => play({ do: "deliver", id: message.id }));
    dots.append(dot);
  }
  moveDots(now);
}

// Each dot stands on the way from its sender to its receiver. A dot waits
// half way unless messages land by themselves.
function moveDots(now) {
  const at = layout(view);
  const travel = TRAVEL_MS / auto.scale;
  view.wire.forEach((message, i) => {
    const dot = $("net-dots").querySelector(`[data-id="${message.id}"]`);
    const from = at.get(message.from);
    const to = at.get(message.to);
    if (!dot || !from || !to) return;
    const end = auto.deliver ? 1 : 0.5;
    const t = Math.min(end, (now - (born.get(message.id) ?? now)) / travel);
    // A dot goes from the rim of one circle to the rim of the other, and
    // messages on the same way do not hide each other.
    const dx = to.x - from.x;
    const dy = to.y - from.y;
    const length = Math.hypot(dx, dy) || 1;
    const rim = (NET.r + 7) / length;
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
  if (view && !scene) {
    const travel = TRAVEL_MS / auto.scale;
    const ready = auto.deliver && view.wire.find((m) => now - (born.get(m.id) ?? now) >= travel);
    if (ready) step1({ do: "deliver", id: ready.id });
    else if (auto.timers && now - auto.lastTick >= BEAT_MS / auto.scale) {
      auto.lastTick = now;
      step1({ do: "tick" });
    }
    moveDots(now);
  }
  requestAnimationFrame(frame);
}

// A move of the clocks of the page: kept like a move of the visitor, drawn
// without moving the focus.
function step1(move) {
  act(move);
  remember();
  draw();
}

// The card of the picked role: what it holds, its buttons, and the
// messages that go to it or come from it.
function drawCard() {
  const lane = view.lanes.find((one) => one.id === picked) ?? view.lanes[0];
  const box = $("card");
  const card = laneCard(lane);
  const mine = view.wire.filter((m) => m.to === lane.id || m.from === lane.id);
  const list = el("ul", "card-wire");
  for (const message of mine) {
    const li = el("li");
    const way = message.to === lane.id ? `from ${laneName(view, message.from)}` : `to ${laneName(view, message.to)}`;
    li.append(el("span", "kind", message.kind), el("span", "path", way), el("span", "summary", message.summary));
    const what = `${message.kind} ${way}`;
    li.append(button("Deliver", `Deliver ${what}`, "It lands now", () => play({ do: "deliver", id: message.id }), `card:${message.id}:Deliver`));
    li.append(button("Drop", `Drop ${what}`, "The network loses it", () => play({ do: "drop", id: message.id }), `card:${message.id}:Drop`));
    list.append(li);
  }
  const note = el("p", "aside", mine.length ? `${mine.length} message(s) in flight to or from it.` : "No message in flight to or from it.");
  box.replaceChildren(card, note, list);
}

// The grids that the matchmakers hold, newest ballot first: what a new
// leader learns before its phase 1.
function drawGrids() {
  const body = $("grids-body");
  body.replaceChildren(...gridRows(view).map((grid) => {
    const tr = el("tr");
    const rows = el("td");
    for (const row of grid.rows) rows.append(el("div", "", row.join(" · ")));
    tr.append(el("td", "", grid.ballot), rows, el("td", "", grid.kind === "reconfiguration" ? "the leader moves to a new grid" : "a campaign registers its grid"), el("td", "aside", grid.at.join(", ")));
    return tr;
  }));
  $("grids-empty").hidden = (view.grids ?? []).length > 0;
}

// The messages in flight, as a list with buttons.
function drawWire() {
  const list = el("ol", "wire-list");
  for (const message of view.wire) {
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
    list.append(li);
  }
  $("wire-count").textContent = view.wire.length ? `${view.wire.length} message(s) in flight. Click a mark, or Deliver, to make it land.` : "Nothing is in flight.";
  $("wire").replaceChildren(list);
}

function drawLog() {
  const body = $("log-body");
  body.replaceChildren();
  for (const line of logLines(view)) {
    const tr = el("tr", line.two ? "two" : "");
    tr.append(el("td", "", String(line.slot)));
    const values = el("td");
    const by = el("td");
    for (const v of line.values) {
      values.append(el("div", "", v.value));
      by.append(el("div", "aside", v.by.join(", ")));
    }
    tr.append(values, by);
    body.append(tr);
  }
  $("log-empty").hidden = view.log.length > 0;
}

function drawSaid() {
  const said = $("said");
  said.replaceChildren(...view.said.map((line) => el("li", "", line)));
  $("refused").textContent = refused ? `Refused: ${refused}.` : "";
  $("count").textContent = `${moves.length} move(s)`;
}

// What the journal holds, counted from the lanes of the engine.
function drawShape() {
  const count = (kind, pick = () => true) => view.lanes.filter((lane) => lane.kind === kind && pick(lane)).length;
  $("shape").textContent = `This journal: ${count("acceptor", (l) => !l.spare)} acceptors in a grid and ${count("acceptor", (l) => l.spare)} spare, ${count("matchmaker")} matchmakers, ${count("batcher")} batchers, ${count("proxy")} proxy leaders, ${count("replica")} replicas and ${count("unbatcher")} unbatchers.`;
  const select = $("replica");
  const chosen = select.value;
  select.replaceChildren(...view.lanes.filter((lane) => lane.kind === "replica").map((lane) => {
    const option = el("option", "", lane.up ? lane.name : `${lane.name} (down)`);
    option.value = lane.id.slice(1);
    option.disabled = !lane.up;
    return option;
  }));
  const up = [...select.options].find((o) => o.value === chosen && !o.disabled) ?? [...select.options].find((o) => !o.disabled);
  if (up) select.value = up.value;
  $("read").disabled = !up;
}

function draw() {
  drawScene();
  drawShape();
  drawSafe();
  drawNet();
  drawCard();
  drawGrids();
  drawLanes();
  drawWire();
  drawLog();
  drawSaid();
  $("next").disabled = view.wire.length === 0;
  $("settle").disabled = view.wire.length === 0;
  $("undo").disabled = moves.length === 0;
}

// ---- the page -----------------------------------------------------------------

function wire() {
  $("write").onsubmit = (event) => {
    event.preventDefault();
    const value = $("value").value.trim() || "x";
    play({ do: "write", value });
  };
  $("read").onclick = () => play({ do: "read", replica: Number($("replica").value) });
  $("next").onclick = () => play({ do: "next" });
  $("settle").onclick = () => play({ do: "settle" });
  $("tick").onclick = () => play({ do: "tick" });
  $("undo").onclick = () => {
    scene = null;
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
    if ($("scene").value) startScene($("scene").value, 0);
    else { scene = null; reset([]); }
    remember();
    draw();
  };
  $("scene-next").onclick = () => {
    runStep(scene.steps[step++]);
    remember();
    draw();
    ($("scene-next").hidden ? $("scene-check") : $("scene-next")).focus();
  };
  $("auto-deliver").onchange = () => { auto.deliver = $("auto-deliver").checked; };
  $("auto-timers").onchange = () => { auto.timers = $("auto-timers").checked; auto.lastTick = performance.now(); };
  $("scale").oninput = () => {
    auto.scale = Number($("scale").value);
    $("scale-out").textContent = `${auto.scale}×`;
  };
  $("reset").onclick = () => {
    scene = null;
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
  if (sceneOf(named.get("scene"))) startScene(named.get("scene"), Number(named.get("step")) || 0);
  else reset(movesOf(location.hash));
  $("read-course").href = new URL(COURSE.read, ROOT).href;
  $("app").hidden = false;
  wire();
  draw();
  requestAnimationFrame(frame);
}

main();
