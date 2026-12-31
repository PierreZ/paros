// The live cell of the home page: one journal on the nodes of a cell, and one
// button on each node that kills it, then starts it. The cell is the one of the
// cell playground: its worker (playground/worker.js) and its reading of the answers
// (playground/cell.js). Nothing of the cell loads before the first click.
import { KINDS, TOUR, ghosts, heard, keep, listed, moveText, moves, numberOf, rolesOn, shown, time } from "./playground/cell.js";

const $ = (id) => document.getElementById(id);
// The commands of the tour before its first fault: they form the cell, create the
// journal and write one record.
const SETUP = TOUR.slice(0, TOUR.findIndex((step) => step.act)).map((step) => step.run);
const JOURNAL = "acme/default/orders";
// Simulated ms for each real ms, the first speed of the playground: a reader can
// follow the roles that move in a few seconds of the cell.
const SPEED = 2;
// How long a role that moved stays lit, in simulated ms, as in the playground.
const LIT = 15_000;
const MOVES = 4;
const LINES = 3;
const HEALTH = { healthy: ["●", "done"], healing: ["…", "shared"], short: ["✕", "gap"] };
const STATE = { up: "● up", down: "✕ down", starting: "◌ starting" };

const fresh = () => ({
  worker: null,
  // off, loading, forming (the commands of SETUP run), runs, or failed.
  phase: "off",
  why: "",
  step: null,
  cell: null,
  silent: null,
  // When the cell answered last, when the last fault came, and whether the engine
  // did not take the fault of the last click yet.
  cellAt: 0,
  faultAt: -1,
  breaking: false,
  // The last answer of `journal status`, and the roles that moved since.
  journal: null,
  moved: [],
  // The place in SETUP, the number of its command, and what it said beside its answer.
  at: 0,
  command: null,
  said: "",
  lines: [],
});
let state = fresh();

function put(node, text) {
  if (node.textContent !== text) node.textContent = text;
}

const nodes = () => (state.step?.nodes ?? []).filter((node) => node.state !== "off");
/** Whether the cell answered since the last fault. */
const known = () => Boolean(state.cell) && !state.breaking && !state.silent && state.cellAt > state.faultAt;

// ---- the worker ----

function start() {
  if (state.phase !== "off" && state.phase !== "failed") return;
  state = fresh();
  state.phase = "loading";
  const worker = new Worker(new URL("./playground/worker.js", import.meta.url), { type: "module" });
  state.worker = worker;
  worker.onmessage = ({ data }) => { if (state.worker === worker) receive(data); };
  worker.onerror = (event) => { if (state.worker === worker) failed(event.message || "the worker does not start"); };
  worker.postMessage({ type: "speed", value: SPEED });
  worker.postMessage({ type: "start", seed: 1, nodes: Number($("home-cell").dataset.nodes) });
  clock();
  draw();
}

/** A hidden tab stops the clock of the cell. */
function clock() {
  state.worker?.postMessage({ type: "pause", value: document.hidden });
}

function failed(why) {
  state.worker?.terminate();
  Object.assign(state, { worker: null, phase: "failed", why });
  draw();
}

// The page asks one thing at a time: a command of SETUP, or a fault.
const ask = (request) => state.worker.postMessage({ type: "ask", id: 0, request });

function setup() {
  if (state.at === SETUP.length) { state.phase = "runs"; return; }
  say(`$ ${shown(SETUP[state.at])}`);
  ask({ ask: "run", line: SETUP[state.at] });
}

function receive(data) {
  if (data.type === "started") {
    state.phase = "forming";
    setup();
  } else if (data.type === "reply") {
    // The step of the page can be older than the worker at the click, never at the reply.
    if (state.breaking && data.reply.reply !== "refused") state.faultAt = state.step.now_ms;
    state.breaking = false;
    if (data.reply.reply === "refused") {
      if (state.phase === "forming") return failed(data.reply.why);
      say(`Error: ${data.reply.why}`);
    } else if (data.reply.reply === "runs") state.command = data.reply.command;
  } else if (data.type === "went") {
    const { step } = data;
    state.step = step;
    for (const one of step.printed) {
      say(one.text);
      if (one.command === state.command) state.said = one.text;
    }
    const ended = step.exits.find((one) => one.command === state.command);
    if (ended && state.phase === "forming") {
      if (ended.status !== 0) return failed(state.said);
      state.at += 1;
      state.command = null;
      setup();
    }
  } else if (data.type === "saw") {
    saw(data);
  } else if (data.type === "failed") {
    return failed(data.message);
  }
  draw();
}

function saw({ what, at, json }) {
  if (what === "cell") {
    state.cellAt = at;
    Object.assign(state, heard(state.cell, json));
  }
  if (what === "journal" && json.journal === JOURNAL && !json.error) {
    const moved = moves(state.journal, json).map((one) => ({ at, ...one })).reverse();
    // A swap is two entries and one line.
    state.moved = keep([...moved, ...state.moved], at, 2 * MOVES, LIT);
    state.journal = json;
  }
}

/** Keeps the last lines. The time of a write is no measure of paros, and the text
 * under the cell says that the world is simulated, so both marks go. */
function say(text) {
  const lines = text.trim().split("\n").map((line) => line.replace(/ \(\d+ ms\)$/, "").replace(/^# sim: /, ""));
  state.lines = [...state.lines, ...lines].slice(-LINES);
}

function act(fault, node) {
  state.breaking = true;
  ask({ ask: "break", fault, node });
  draw();
}

// ---- the picture ----

/** `text` with the number of each node in place of its address, as the cards have it. */
const numbered = (text) => nodes().reduce((now, one) => now.replaceAll(one.address, String(one.node)), text);

/** The health chip and one sentence: what the cell says of itself. */
function words() {
  const { phase, cell, silent, why } = state;
  if (phase === "failed") return ["✕ stopped", "gap", `The cell stopped: ${why}`];
  if (phase === "loading") return ["loading", "", "The browser loads the cell."];
  if (phase === "forming") return ["forming", "", TOUR[state.at].say];
  if (silent) return ["no answer", "gap", numbered(silent)];
  if (!known()) return ["asking again", "", "You changed a node, and the cell did not answer since."];
  const [glyph, kind] = HEALTH[cell.state] ?? ["?", ""];
  // The chip says the health of the journals. The issues that name them also name the
  // journals of paros itself, which this page does not show.
  const others = cell.issues.filter((issue) => !issue.journals);
  const issues = (others.length ? others : cell.issues).map((issue) => issue.message).join(" ");
  return [`${glyph} ${cell.state.replaceAll("_", " ")}`, kind, numbered(issues) || (cell.available ? "The cell is available." : "")];
}

/** The journal has controllers of its own: the ★ is the one of the cell. */
const named = (role) => role.replace(/controller$/, "journal controller");

function drawNode(card) {
  const number = Number(card.dataset.node);
  const node = nodes().find((one) => one.node === number);
  if (!node) return;
  const { cell, journal, moved, step } = state;
  const now = step.now_ms;
  card.classList.toggle("down", node.state === "down");
  put(card.querySelector(".state"), STATE[node.state] ?? node.state);

  const came = (seat) => moved.some((one) => now - one.at < LIT && one.seat === seat && one.took.includes(node.address));
  const roles = rolesOn(node, journal).sort((a, b) => KINDS.indexOf(a.seat.replace("spare ", "")) - KINDS.indexOf(b.seat.replace("spare ", "")))
    .map((role) => ({
      text: `${role.state === "up" ? (role.spare ? "○ " : "") : role.state === "down" ? "✕ " : "? "}${named(role.text)}`,
      kind: role.state === "up" && came(role.seat) ? "lit" : role.state,
    }));
  if (known() && cell.controller_state === "up" && numberOf(cell.controller, nodes()) === number) roles.unshift({ text: "★ controller of the cell", kind: "up" });
  for (const [place, to] of ghosts(moved, now, LIT, nodes())) {
    const [, kind, address] = place.split("|");
    // A member that left a node can still be a spare there.
    if (address === node.address && !rolesOn(node, journal).some((role) => role.seat.replace("spare ", "") === kind)) roles.push({ text: `${named(kind)} ${to}`, kind: "gone" });
  }
  const list = card.querySelector(".roles");
  const seen = JSON.stringify(roles);
  if (list.dataset.seen !== seen) {
    list.dataset.seen = seen;
    list.replaceChildren(...roles.map(({ text, kind }) => Object.assign(document.createElement("li"), { textContent: text, className: kind })));
  }

  // The engine says which fault is possible. One node is down at a time, and the
  // next fault waits for a healthy cell.
  const button = card.querySelector("button");
  const fault = node.state === "down" ? "start" : "kill";
  const possible = step.acts.some((one) => one.fault === fault && one.node === number);
  // Without the roles of the journal before the fault, the page would miss the moves.
  const calm = known() && journal && cell.state === "healthy" && nodes().every((one) => one.state === "up");
  put(button, fault === "start" ? `▶ Start node ${number}` : `✕ Kill node ${number}`);
  button.setAttribute("aria-disabled", String(!(state.phase === "runs" && !state.breaking && possible && (fault === "start" || calm))));
  button.dataset.fault = fault;
}

let drawing = false;
function draw() {
  if (drawing) return;
  drawing = true;
  requestAnimationFrame(() => {
    drawing = false;
    const [health, kind, sentence] = words();
    put($("cell-health"), health);
    $("cell-health").className = `chip-status ${kind}`;
    put($("cell-say"), sentence);
    put($("cell-time"), time(state.step?.now_ms ?? 0));
    $("cell-start").hidden = state.phase !== "failed";
    put($("cell-start"), "Start again");
    for (const card of document.querySelectorAll(".cell-node")) {
      if (state.phase === "failed") card.querySelector("button").setAttribute("aria-disabled", "true");
      else drawNode(card);
    }
    const where = (addresses) => addresses.map((address) => `node ${numberOf(address, nodes()) ?? address}`).join(", ");
    const lines = listed(state.moved, MOVES).map((one) => `${time(one.at)} ${moveText(one, where)}`);
    if ($("cell-moves").dataset.seen !== lines.join("\n")) {
      $("cell-moves").dataset.seen = lines.join("\n");
      $("cell-moves").replaceChildren(...lines.map((line) => Object.assign(document.createElement("li"), { textContent: line })));
    }
    put($("cell-log"), state.lines.join("\n"));
  });
}

if (typeof Worker === "function" && typeof WebAssembly === "object") {
  $("home-cell").hidden = false;
  $("cell-start").onclick = start;
  for (const link of document.querySelectorAll("[data-start-cell]")) link.addEventListener("click", start);
  for (const card of document.querySelectorAll(".cell-node")) {
    const button = card.querySelector("button");
    button.onclick = () => {
      if (button.getAttribute("aria-disabled") === "false") act(button.dataset.fault, Number(card.dataset.node));
    };
  }
  document.addEventListener("visibilitychange", clock);
} else $("no-wasm").hidden = false;
