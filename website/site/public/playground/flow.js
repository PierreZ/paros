// The flow playground: one journal of paros-consensus in wasm (the `paxos`
// bundle, class Flow), moved one message at a time by the visitor. The view
// comes from the engine; this file only draws it and sends moves.
//
// Addresses: `#moves=<words>` plays the moves of a visitor again
// (flow-view.js `encode`), and `#scene=<id>&step=<n>` plays the first n steps
// of a scene (flow-scenes.js).
import { COURSE, columns, encode, grouped, laneName, logLines, movesOf } from "./flow-view.js";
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
  const card = el("div", `lane ${lane.kind}${lane.up ? "" : " down"}${lane.leads ? " leads" : ""}${lane.spare ? " spare" : ""}`);
  card.dataset.lane = lane.id;
  const head = el("div", "lane-head");
  head.append(course(lane.kind, lane.name));
  if (lane.leads) head.append(el("span", "chip-status accent", "leader"));
  if (lane.grid) head.append(el("span", "aside", `row ${lane.grid[0] + 1}, column ${lane.grid[1] + 1}`));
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

// The messages in flight: a column for each lane, a row for each message, a
// mark at its sender and an arrow to its receiver.
function drawWire() {
  const col = columns(view);
  const wide = 34;
  const tall = 22;
  const top = 64;
  const rows = view.wire.length;
  const picture = svg("svg", {
    viewBox: `0 0 ${col.size * wide} ${top + Math.max(rows, 1) * tall + 6}`,
    class: "wire-picture",
    // The list under the picture says the same, with buttons.
    "aria-hidden": "true",
  });
  for (const [id, x] of col) {
    const cx = x * wide + wide / 2;
    picture.append(svg("line", { x1: cx, y1: top - 6, x2: cx, y2: top + Math.max(rows, 1) * tall, class: "lane-rule" }));
    const label = svg("text", { x: cx, y: top - 10, class: "lane-label", transform: `rotate(-60 ${cx} ${top - 10})` });
    label.textContent = id;
    picture.append(label);
  }
  view.wire.forEach((message, i) => {
    const y = top + i * tall + tall / 2;
    const from = col.get(message.from) * wide + wide / 2;
    const to = col.get(message.to) * wide + wide / 2;
    const g = svg("g", { class: "mark", "data-id": message.id });
    g.append(svg("line", { x1: from, y1: y, x2: to, y2: y, class: "flight" }));
    const dir = to >= from ? 1 : -1;
    g.append(svg("path", { d: `M${to} ${y} l${-6 * dir} -4 l0 8 z`, class: "head" }));
    g.append(svg("circle", { cx: from, cy: y, r: 5, class: "dot" }));
    const title = svg("title", {});
    title.textContent = `${message.kind}: ${laneName(view, message.from)} to ${laneName(view, message.to)}`;
    g.append(title);
    g.addEventListener("click", () => play({ do: "deliver", id: message.id }));
    picture.append(g);
  });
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
  $("wire").replaceChildren(picture, list);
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
}

main();
