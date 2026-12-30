// The flow playground: one journal of paros-consensus in wasm (the `paxos`
// bundle, class Flow), moved one message at a time by the visitor. The view
// comes from the engine; this file only draws it and sends moves.
import { COURSE, columns, decode, encode, grouped, laneName, logLines } from "./flow-view.js";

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
function button(text, title, onclick, cls = "btn small") {
  const b = el("button", cls, text);
  b.type = "button";
  if (title) b.title = title;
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
  const hash = moves.length ? `#moves=${encode(moves)}` : "";
  history.replaceState(null, "", location.pathname + location.search + hash);
}

function play(move) {
  act(move);
  remember();
  draw();
}

function reset(list) {
  if (flow?.free) flow.free();
  flow = new engine.Flow();
  view = JSON.parse(flow.view());
  moves = [];
  for (const move of list) act(move);
  refused = "";
}

// ---- drawing ------------------------------------------------------------------

function drawSafe() {
  const safe = $("safe");
  safe.className = `safe ${view.safe ? "holds" : "broken"}`;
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
  if (lane.up) {
    hands.append(button("Crash", `${lane.name} stops`, () => play({ do: "crash", who: lane.id })));
    if (lane.kind === "acceptor" && !lane.leads) hands.append(button("Campaign", `${lane.name} asks to lead at a higher ballot`, () => play({ do: "campaign", who: lane.id })));
  } else {
    hands.append(button("Restart", `${lane.name} starts again`, () => play({ do: "restart", who: lane.id })));
  }
  if (lane.kind === "acceptor" && !lane.spare && view.leader) {
    hands.append(button("Replace", `The leader moves the journal to a grid without ${lane.name}`, () => play({ do: "replace", dead: lane.id })));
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
    role: "img",
    "aria-label": `${rows} message(s) in flight`,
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
    li.append(button("Deliver", "It lands now", () => play({ do: "deliver", id: message.id })));
    li.append(button("Drop", "The network loses it", () => play({ do: "drop", id: message.id })));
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

function draw() {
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
    const kept = moves.slice(0, -1);
    reset(kept);
    remember();
    draw();
  };
  $("reset").onclick = () => {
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
  const hash = new URLSearchParams(location.hash.slice(1));
  reset(decode(hash.get("moves")));
  $("app").hidden = false;
  wire();
  draw();
}

main();
