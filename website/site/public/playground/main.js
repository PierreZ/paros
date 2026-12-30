// The playground: a live cell of five to nine nodes in a web worker (worker.js), its
// picture, the blocks that write `parosctl` lines, and a terminal. Each click
// prints the line that it runs. The cell itself is the libraries of parosd and
// parosctl (crates/support/paros-wasm, "The live cell").
import { FAULTS, TOUR, free, heard, moves, numberOf, ofParos, partOf, partsOn, record, shown, time, word } from "./cell.js";

const $ = (id) => document.getElementById(id);
// The most lines of the terminal: an old line goes when a new one comes.
const LINES = 400;
const WAITS = "The clock is paused: it goes on with Resume.";
// How long a role that moved stays lit, in simulated ms.
const LIT = 15_000;
// The most moves that the picture lists.
const MOVES = 6;
// "Go to the next change" runs the cell as fast as the browser can, and stops when a
// role moves, the health of the cell or of a journal changes, or this much
// simulated time went by with no change.
const RUSH = 1_000;
const RUSH_MS = 120_000;

function el(tag, props = {}, ...children) {
  const made = Object.assign(document.createElement(tag), props);
  made.append(...children);
  return made;
}

/** A button that is off keeps the focus, so the keyboard keeps its place. */
function off(button, yes) {
  button.setAttribute("aria-disabled", String(yes));
}
const isOff = (button) => button.getAttribute("aria-disabled") === "true";

/** Writes `text` in `node` only when it changed, so nothing blinks. */
function put(node, text) {
  if (node.textContent !== text) node.textContent = text;
}

// ---- what the page knows ----

const fresh = () => ({
  worker: null,
  // A cell that is loading, running, or failed.
  phase: "off",
  step: null,
  rate: null,
  tenants: [],
  cell: null,
  // When the picture asked for `cell`, and when the last fault came.
  cellAt: 0,
  faultAt: -1,
  // Why the cell gives no answer now, or null.
  silent: null,
  // The commands of the visitor leave no room for a question of the picture.
  full: false,
  // The last answer of `status journal` for each journal, by name.
  answers: new Map(),
  // The roles that moved, the last one first: { at, journal, seat, left, took }.
  moved: [],
  // When each role came to a node: "journal|address|seat" to the time.
  lit: new Map(),
  // The requests that the worker did not answer yet, by id.
  asked: new Map(),
  // The commands that the terminal shows, by the number of the engine.
  commands: new Map(),
  // While "Go to the next change" runs: when it began. Else null.
  rush: null,
  // How many nodes the cell had at its start.
  startedWith: 0,
  tour: 0,
  // Whether the step of the tour runs.
  touring: false,
  error: null,
});
let state = fresh();
let ids = 0;
let paused = false;

// The nodes of the world, with the ones that are off: they are not in the cell yet.
const world = () => (state.phase === "runs" ? state.step?.nodes ?? [] : []);
const nodes = () => world().filter((node) => node.state !== "off");
const journals = () => (state.phase === "runs" ? state.cell?.journals ?? [] : []);

function view() {
  const { cell, step, silent } = state;
  const old = state.cellAt <= state.faultAt;
  // Who controls the cell is not known until it answers.
  const known = !old && !silent;
  const controllerNode = known && cell?.controller_state === "up" ? numberOf(cell.controller, nodes()) : null;
  return { nodes: nodes(), acts: step?.acts ?? [], cell, old, silent, controllerNode };
}

// ---- the worker ----

function start() {
  state.worker?.terminate();
  state = fresh();
  state.phase = "loading";
  paused = false;
  speaker = null;
  $("log").replaceChildren();
  $("running").replaceChildren();
  const seed = Math.max(0, Math.floor(Number($("seed").value) || 0));
  $("seed").value = String(seed);
  const count = Number($("count").value);
  state.startedWith = count;
  const worker = new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
  state.worker = worker;
  worker.onmessage = ({ data }) => {
    if (state.worker === worker) receive(data);
  };
  worker.onerror = (event) => {
    if (state.worker === worker) failed(event.message || "the worker does not start");
  };
  worker.postMessage({ type: "speed", value: Number($("speed").value) });
  worker.postMessage({ type: "start", seed, nodes: count });
  clock();
  draw();
}

function clock() {
  state.worker?.postMessage({ type: "pause", value: paused || document.hidden });
}

function receive(data) {
  if (data.type === "started") {
    state.phase = "runs";
  } else if (data.type === "reply") {
    const answered = state.asked.get(data.id);
    state.asked.delete(data.id);
    answered(data.reply);
  } else if (data.type === "went") {
    went(data);
  } else if (data.type === "saw") {
    saw(data);
  } else if (data.type === "failed") {
    failed(data.message);
  }
  draw();
}

function failed(message) {
  put($("failed-say"), state.phase === "loading"
    ? "The cell did not load. Look at the network of this browser, then start again."
    : "This is a bug of the page or of paros. Start the cell again.");
  state.phase = "failed";
  state.error = message;
  state.worker?.terminate();
  state.worker = null;
  $("running").replaceChildren();
  draw();
}

function ask(request, answered) {
  ids += 1;
  state.asked.set(ids, answered);
  state.worker.postMessage({ type: "ask", id: ids, request });
}

function saw(heard) {
  const before = healthOf();
  const moved = look(heard);
  if (state.rush === null) return;
  if (moved) settle(`A role moved at ${time(heard.at)}: see Last moves.`);
  else if (changed(before, healthOf())) settle(`The health changed at ${time(heard.at)}.`);
}

/** Keeps what the picture asked, and gives how many roles moved. */
function look({ what, at, json }) {
  if (what === "tenants" && json.tenants) {
    state.tenants = json.tenants.filter((one) => !one.used_by_paros).map((one) => one.tenant);
  }
  if (what === "cell") {
    state.cellAt = at;
    Object.assign(state, heard(state.cell, json));
    // A journal that the cell does not have now has no roles.
    if (json.every_journal_is_known && json.journals) {
      const named = new Set(json.journals.map((one) => one.journal));
      for (const name of state.answers.keys()) if (!named.has(name)) state.answers.delete(name);
    }
  }
  if (what === "journal" && !json.error && json.journal) {
    const moved = moves(state.answers.get(json.journal), json);
    for (const one of moved) for (const node of one.took) state.lit.set(`${one.journal}|${node}|${one.seat}`, at);
    state.moved = [...moved.map((one) => ({ at, ...one })).reverse(), ...state.moved].slice(0, MOVES);
    state.answers.set(json.journal, json);
    return moved.length;
  }
  return 0;
}

/** Ends "Go to the next change", and says why in the terminal. */
function settle(why) {
  if (state.rush === null) return;
  state.rush = null;
  state.worker?.postMessage({ type: "speed", value: Number($("speed").value) });
  print("note", why, 0);
}

function rush() {
  if (state.rush !== null) return settle("You stopped the run to the next change.");
  state.rush = state.step?.now_ms ?? 0;
  paused = false;
  clock();
  state.worker.postMessage({ type: "speed", value: RUSH });
  draw();
}

/** The health of the cell and of each journal that answered, by name. */
const healthOf = () => new Map([["", state.cell?.state], ...[...state.answers.values()].map((one) => [one.journal, one.state])]);
/** Whether a health that both `before` and `after` know differs. A journal that comes or goes is no change of health. */
const changed = (before, after) => [...before].some(([name, health]) => after.has(name) && after.get(name) !== health);

function went({ step, rate, full }) {
  Object.assign(state, { step, rate, full });
  if (state.rush !== null && step.now_ms - state.rush > RUSH_MS) settle(`Nothing changed in ${RUSH_MS / 1000} s of the cell.`);
  for (const one of step.printed) {
    if (one.command === null) print("world", one.text, one.at_ms);
    else print(one.from, one.text, one.at_ms, one.command);
  }
  for (const { command, status } of step.exits) ended(command, status);
}

// ---- the terminal ----

const log = () => $("log");
// The command whose text came last: the text of another one says whose it is.
let speaker = null;

function add(node) {
  const box = log();
  const atEnd = box.scrollHeight - box.scrollTop - box.clientHeight < 24;
  box.append(node);
  while (box.childElementCount > LINES) box.firstElementChild.remove();
  if (atEnd) box.scrollTop = box.scrollHeight;
  put($("last"), node.textContent.trim().split("\n").at(-1));
  return node;
}

function print(from, text, at, command = null) {
  if (command !== speaker && command !== null) {
    add(el("div", { className: "line again", textContent: `… ${shown(state.commands.get(command).line)}` }));
  }
  speaker = command;
  const line = el("div", { className: `line ${from}` });
  if (from === "world") line.append(el("span", { className: "at", textContent: time(at) }), " ");
  line.append(text.replace(/\n$/, ""));
  add(line);
}

/** Runs a line of `parosctl`, and prints it as a shell does. `done` gets whether
 * it worked, and whether the engine refused to run it. A `quiet` line prints
 * nothing when the engine refuses it. */
function run(line, done = () => {}, quiet = false) {
  const prompt = el("div", { className: "line prompt" }, `$ ${shown(line)}`);
  ask({ ask: "run", line }, (reply) => {
    if (quiet && reply.reply === "refused") return done(false, true);
    add(prompt);
    if (reply.reply === "refused") {
      speaker = null;
      print("note", refusal(reply), 0);
      return done(false, true);
    }
    // Under the terminal, so that it stays when the first lines of the command go.
    const stop = el("button", { className: "stop", type: "button", textContent: `Stop ${shown(line)}`, title: "Stops the command, as Ctrl-C" });
    stop.onclick = () => ask({ ask: "stop", command: reply.command }, () => {});
    $("running").append(stop);
    speaker = reply.command;
    state.commands.set(reply.command, { line, stop, done });
  });
}

const refusal = ({ why }) => `Error: ${why}`;

function ended(number, status) {
  const command = state.commands.get(number);
  if (!command) return;
  command.stop.remove();
  state.commands.delete(number);
  if (speaker === number) speaker = null;
  command.done(status === 0);
}

function act(one, done = () => {}) {
  ask({ ask: "break", ...one }, (reply) => {
    if (reply.reply === "refused") {
      speaker = null;
      print("note", refusal(reply), 0);
    } else {
      // It comes at the start of the next step.
      state.faultAt = state.step.now_ms;
    }
    done(reply.reply !== "refused");
  });
}

// ---- a loop of writes ----

// The longest loop, in seconds of the cell.
const LONGEST = 600;
const secondsOf = (text) => (/^\d+$/.test(text.trim()) && Number(text) >= 1 && Number(text) <= LONGEST ? Number(text) : null);

/**
 * Writes one record after the other to `journal` for `seconds` of the cell. Each
 * write is a line of `parosctl`, as a person in a shell loop types it. A write
 * that fails is counted, and the loop goes on.
 */
function writeFor(journal, seconds) {
  const mine = state;
  const end = state.step.now_ms + seconds * 1000;
  const counts = { written: 0, failed: 0 };
  let stopped = false;
  const stop = el("button", { className: "stop", type: "button", textContent: `Stop the writes to ${journal}` });
  const finish = (why) => {
    stop.remove();
    if (mine !== state) return;
    speaker = null;
    print("note", `${counts.written} records written to ${journal}, ${counts.failed} writes failed: ${why}.`, 0);
    draw();
  };
  stop.onclick = () => { stopped = true; };
  $("running").append(stop);
  const one = (n) => {
    // A new cell or a cell that failed ends the loop: its Stop went with it.
    if (mine !== state || state.phase !== "runs") return;
    if (stopped) return finish("stopped");
    if (state.step.now_ms >= end) return finish(`${seconds} s went by`);
    run(`journal write ${word(journal)} ${record(`record ${n}`)}`, (worked, refused) => {
      // A refused line did not run: it waits for a free place.
      if (refused) return setTimeout(() => one(n), 250);
      counts[worked ? "written" : "failed"] += 1;
      one(n + 1);
    }, true);
  };
  one(1);
}

// ---- the tour ----

function next() {
  if (isOff($("tour-next"))) return;
  const [mine, at] = [state, state.tour];
  const step = TOUR[at];
  state.touring = true;
  const done = (worked) => {
    // A skip or a new cell can come before the answer.
    if (mine !== state || at !== state.tour) return;
    state.touring = false;
    if (worked) state.tour += 1;
    draw();
  };
  if (step.run) run(step.run, done);
  else act(step.act(view()), done);
  draw();
}

function drawTour() {
  const step = TOUR[state.tour];
  $("tour").hidden = state.phase !== "runs";
  put($("tour-count"), step ? `Tour ${state.tour + 1}/${TOUR.length}` : "Tour");
  put($("tour-say"), step ? step.say : "The tour ends here. Now break the cell in your own way.");
  $("tour-next").hidden = !step;
  $("tour-skip").hidden = !step;
  if (!step) { put($("tour-why"), ""); return; }
  const why = state.touring ? (paused ? WAITS : "It runs.") : (step.why?.(view()) ?? null);
  const fault = step.act && !why ? step.act(view()) : null;
  put($("tour-next"), step.run ? shown(step.run) : fault ? `${FAULTS[fault.fault]}: node ${fault.node}` : "Wait");
  off($("tour-next"), Boolean(why));
  put($("tour-why"), why ?? "");
}

// ---- the picture ----

const HEALTH = { healthy: "done", healing: "shared", short: "gap" };
// The states are the words of parosctl, as `no_answer`.
const chip = (text, kind = "") => el("span", { className: `chip-status ${kind}`, textContent: text.replaceAll("_", " ") });

/** Builds the children of `box` again only when `seen` changed. */
function redraw(box, seen, build) {
  const now = JSON.stringify(seen);
  if (box.dataset.seen === now) return;
  box.dataset.seen = now;
  // The button that has the focus can go with its state, as Kill when a node is
  // down. The first button of the box then takes the focus.
  const at = box.contains(document.activeElement) ? document.activeElement.textContent : null;
  box.replaceChildren(...build());
  if (at === null) return;
  const buttons = [...box.querySelectorAll("button")];
  (buttons.find((one) => one.textContent === at) ?? buttons[0])?.focus({ preventScroll: true });
}

const STATE = { up: ["● up", "done"], starting: ["◌ starting", ""], down: ["✕ down", "gap"] };
const GLYPH = { up: "●", down: "✕" };

function drawNode(card, node, number) {
  if (!node) {
    card.className = "node off";
    redraw(card, number, () => [el("div", { className: "node-head" }, el("b", { textContent: `Node ${number}` }))]);
    return;
  }
  const { acts, controllerNode } = view();
  const now = state.step?.now_ms ?? 0;
  const parts = partsOn(node, state.answers).map((part) => ({
    ...part,
    journals: part.journals.map((one) => ({
      ...one,
      roles: one.roles.map((role) => ({ ...role, lit: now - (state.lit.get(`${one.journal}|${node.address}|${role.seat}`) ?? -LIT) < LIT })),
    })),
  }));
  const mine = acts.filter((one) => one.node === node.node).map((one) => one.fault);
  const leads = controllerNode === node.node;
  card.className = `node ${node.state}${node.cut ? " cut" : ""}`;
  redraw(card, [node, parts, mine, leads], () => {
    const head = el("div", { className: "node-head" }, el("b", { textContent: `Node ${node.node}` }));
    if (leads) head.append(el("span", { className: "leads", textContent: "★", title: "The controller of the cell" }));
    head.append(chip(...STATE[node.state]));
    if (node.cut) head.append(chip("✕ cut", "shared"));
    const about = el("div", { className: "about", textContent: node.address });
    if (node.disks > 1) about.append(` · disk ${node.disks}`);
    // The cell has an actor beside its journals: its controller.
    const cell = parts.find((part) => part.title === "Cell") ?? (leads ? { title: "Cell", journals: [] } : null);
    const others = parts.filter((part) => part !== cell);
    const shownParts = cell ? [cell, ...others] : others;
    const list = el("div", { className: "parts" }, ...shownParts.map((part) => {
      const items = part.journals.map((one) => el("li", {},
        el("span", { className: "name", textContent: one.short, title: one.journal }), " ",
        ...one.roles.map((role) => el("span", {
          className: `role ${role.spare ? "spare" : ""} ${role.state}${role.lit ? " lit" : ""}`,
          textContent: `${GLYPH[role.state] ?? "?"} ${role.text}`,
        }))));
      if (part === cell && leads) items.unshift(el("li", { className: "actor", textContent: "★ controller of the cell" }));
      return el("section", { className: "part" }, el("h4", { textContent: part.title }), el("ul", { className: "roles" }, ...items));
    }));
    const buttons = Object.entries(FAULTS).filter(([fault]) => mine.includes(fault)).map(([fault, text]) => {
      const button = el("button", { type: "button", textContent: text });
      button.dataset.fault = fault;
      button.setAttribute("aria-label", `${text}: node ${node.node}`);
      button.onclick = () => act({ fault, node: node.node });
      return button;
    });
    return [head, about, list, el("div", { className: "faults" }, ...buttons)];
  });
}

function drawPicture() {
  const box = $("nodes");
  const now = nodes();
  // The page itself has the empty nodes.
  // One card for each node, or for each node that Start makes.
  const count = now.length || Number($("count").value);
  const cards = () => [...box.querySelectorAll(".node:not(.add)")];
  while (cards().length < count) box.insertBefore(el("div", { className: "node off" }), box.querySelector(".add"));
  while (cards().length > count) cards().at(-1).remove();
  for (const [at, card] of cards().entries()) drawNode(card, now[at], at + 1);
  // The next node that is off and that Start can add.
  const { acts } = view();
  // While the Start of one waits, the tile waits too, so that a second click adds no other node.
  const first = world().find((node) => node.state === "off");
  const next = first && acts.some((one) => one.fault === "start" && one.node === first.node) ? first : null;
  let tile = box.querySelector(".add");
  if (!next) tile?.remove();
  else {
    if (!tile) {
      tile = el("button", { type: "button", className: "node add" });
      box.append(tile);
    }
    put(tile, `+ Add node ${next.node}`);
    tile.title = "It joins the cell with an empty disk, as a new machine.";
    tile.onclick = () => act({ fault: "start", node: next.node });
  }
  const { cell, silent, full } = state;
  const { old } = view();
  redraw($("health"), [state.phase, cell?.state, cell?.issues, old, silent, full], () => {
    if (state.phase !== "runs") return [];
    if (full) return [chip("not asked"), el("span", { textContent: "Your commands take every place. Stop one, and the picture asks again." })];
    if (silent) return [chip("no answer", "gap"), el("span", { textContent: silent })];
    if (!cell) return [el("span", { textContent: "The nodes are in no cell." })];
    if (old) return [chip("asking again"), el("span", { textContent: "You changed a node, and the cell did not answer since." })];
    return [chip(cell.state, HEALTH[cell.state]), el("span", { textContent: cell.issues.map((issue) => issue.message).join(" ") })];
  });
  // The state of a journal from before a fault says nothing of it now.
  const known = !old && !silent;
  redraw($("journals"), [journals(), known, [...state.answers.values()].map((one) => one.issues)], () => journals().map((one) => {
    const says = known ? chip(one.state, HEALTH[one.state]) : chip("not known now");
    // What its controllers wait for, as `status journal` says it.
    const waits = known ? (state.answers.get(one.journal)?.issues ?? []).map((issue) => issue.message) : [];
    return el("span", { className: "journal" }, one.journal, " ", says, ...waits.map((why) => el("span", { className: "waits", textContent: why })));
  }));
  const where = (addresses) => addresses.map((address) => `node ${numberOf(address, now) ?? address}`).join(", ");
  redraw($("moves"), [state.moved], () => state.moved.map((one) => el("li", {},
    el("span", { className: "at", textContent: time(one.at) }), " ",
    `${ofParos(one.journal) ? partOf(one.journal).short : one.journal}: ${one.seat}, `,
    one.left.length ? where(one.left) : "new",
    " → ",
    one.took.length ? where(one.took) : "gone")));
}

// ---- the blocks ----

const text = (key, label, suggest) => ({ key, label, suggest });
const list = (key, label, options) => ({ key, label, options });
const formedFirst = (spec) => (state.cell || spec.id === "init" || spec.id === "status-cell" ? null : "Form the cell first.");
const mine = () => journals().map((one) => one.journal).filter((name) => !ofParos(name));
const journal = list("journal", "Journal", mine);
const names = () => mine().map((name) => name.split("/").at(-1));
const owned = (yes) => ({ journal: name }) => {
  // The writer is known only while the journal answers.
  const writer = state.answers.get(name)?.writer;
  if (!writer) return null;
  return (writer === "everyone") === yes ? null : yes ? "It is claimed." : "It is not claimed.";
};

const BLOCKS = [
  { id: "init", parts: ["cell init"], why: () => (state.cell ? "The cell is formed." : null) },
  { id: "tenant", parts: ["tenant create", text("name", "Tenant", () => free(["acme", "globex", "tenant"], state.tenants))] },
  {
    id: "create",
    parts: ["journal create", list("tenant", "Tenant", () => state.tenants), "/default/", text("name", "Journal", () => free(["orders", "bills", "refunds", "journal"], names()))],
    line: ({ tenant, name }) => `journal create ${word(`${tenant}/default/${name}`)}`,
  },
  {
    id: "write",
    parts: ["journal write", journal, text("record", "Record", () => "hello")],
    line: (values) => `journal write ${word(values.journal)} ${record(values.record)}`,
  },
  { id: "read", parts: ["journal read", journal] },
  { id: "follow", parts: ["journal read", journal, "--follow"] },
  {
    id: "loop",
    parts: ["journal write", journal, "for", text("seconds", "Seconds", () => "30"), "s"],
    why: ({ seconds }) => (secondsOf(seconds) ? null : `Give 1 to ${LONGEST} seconds.`),
    go: ({ journal: name, seconds }) => writeFor(name, secondsOf(seconds)),
  },
  { id: "claim", parts: ["journal claim", journal], why: owned(true) },
  { id: "release", parts: ["journal release", journal], why: owned(false) },
  { id: "status-cell", parts: ["status cell"] },
  { id: "status-journal", parts: ["status journal", journal] },
];

const mounted = BLOCKS.map((spec) => {
  const block = el("div", { className: "block" });
  block.dataset.act = spec.id;
  const inputs = {};
  const button = el("button", { type: "button", className: "go", textContent: "▶" });
  block.append(button);
  for (const part of spec.parts) {
    if (typeof part === "string") { block.append(el("span", { className: "word", textContent: part })); continue; }
    const input = part.options ? el("select", { className: "field" }) : el("input", { className: "field", type: "text", autocomplete: "off", spellcheck: false });
    input.setAttribute("aria-label", part.label);
    input.addEventListener("input", () => { input.dataset.edited = input.value ? "1" : ""; });
    input.addEventListener("keydown", (event) => { if (event.key === "Enter") go(); });
    inputs[part.key] = input;
    block.append(input);
  }
  const one = { spec, block, inputs, button };
  const go = () => {
    if (isOff(button)) return;
    const values = valuesOf(one);
    if (spec.go) spec.go(values);
    else run(spec.line?.(values) ?? spec.parts.map((part) => (typeof part === "string" ? part : word(values[part.key]))).join(" "));
    for (const input of Object.values(inputs)) if (input.tagName === "INPUT") input.dataset.edited = "";
    draw();
  };
  // The bar is a large target for a finger; the button is for the keyboard.
  block.addEventListener("click", (event) => { if (!event.target.closest(".field")) go(); });
  return one;
});

const valuesOf = ({ inputs }) => Object.fromEntries(Object.entries(inputs).map(([key, input]) => [key, input.value]));

function drawBlock(one) {
  const { spec, block, inputs, button } = one;
  const runs = state.phase === "runs";
  let empty = null;
  for (const part of spec.parts) {
    if (typeof part === "string") continue;
    const input = inputs[part.key];
    if (part.suggest) {
      if (!input.dataset.edited && document.activeElement !== input) input.value = part.suggest();
      continue;
    }
    const options = part.options();
    const wanted = input.value;
    redraw(input, options, () => (options.length ? options : [""]).map((value) => el("option", { value, textContent: value || "none" })));
    if (options.includes(wanted) && input.value !== wanted) input.value = wanted;
    if (!options.length) empty ??= part.key === "tenant" ? "Create a tenant first." : "Create a journal first.";
  }
  // The fields stay open when only their values are wrong.
  const closed = runs ? empty : "Start the cell first.";
  const why = (runs ? formedFirst(spec) : null) ?? closed ?? spec.why?.(valuesOf(one)) ?? null;
  block.classList.toggle("disabled", Boolean(why));
  block.title = why ?? "";
  off(button, Boolean(why));
  button.setAttribute("aria-label", `Run: ${spec.parts.map((part) => (typeof part === "string" ? part : part.label)).join(" ")}`);
  for (const input of Object.values(inputs)) input.disabled = Boolean(closed);
}

// ---- the page ----

function drawBar() {
  const { phase, step, rate } = state;
  put($("time"), step ? time(step.now_ms) : "0.0 s");
  const wanted = Number($("speed").value);
  const slow = rate !== null && rate < wanted * 0.8;
  const rushing = state.rush !== null;
  put($("rate"), phase === "loading" ? "loading" : paused ? "paused" : rushing ? "to the next change" : slow ? `${rate.toFixed(1)}× at most` : "");
  put($("rush"), rushing ? "■ Stop" : "⏭ Go to the next change");
  $("rush").disabled = phase !== "runs" || !state.cell;
  put($("pause"), paused ? "▶ Resume" : "❚❚ Pause");
  $("pause").disabled = phase !== "runs";
  put($("start"), phase === "off" ? "▶ Start the cell" : "Start again");
  $("start").classList.toggle("primary", phase === "off" || phase === "failed");
  $("start").disabled = phase === "loading";
  put($("count-note"), phase === "runs" && state.startedWith !== Number($("count").value) ? "on the next start" : "");
  $("line").disabled = phase !== "runs";
  $("failed").hidden = phase !== "failed";
  put($("why"), state.error ?? "");
}

let drawing = false;
/** Draws once for each frame of the screen, however fast the cell runs. */
function draw() {
  if (drawing) return;
  drawing = true;
  requestAnimationFrame(() => {
    drawing = false;
    drawBar();
    drawTour();
    drawPicture();
    for (const one of mounted) drawBlock(one);
  });
}

function mount() {
  $("blocks").replaceChildren(...mounted.map((one) => one.block));
  $("start").onclick = start;
  $("pause").onclick = () => { paused = !paused; clock(); draw(); };
  $("rush").onclick = rush;
  $("count").onchange = () => draw();
  $("speed").onchange = () => { settle("You changed the speed."); state.worker?.postMessage({ type: "speed", value: Number($("speed").value) }); draw(); };
  $("tour-next").onclick = next;
  $("tour-skip").onclick = () => { state.tour += 1; state.touring = false; draw(); };
  document.addEventListener("visibilitychange", clock);
  const typed = [];
  let at = 0;
  $("terminal").onsubmit = (event) => {
    event.preventDefault();
    const line = $("line").value.trim();
    if (!line) return;
    typed.push(line);
    at = typed.length;
    $("line").value = "";
    run(line);
  };
  $("line").onkeydown = (event) => {
    const by = { ArrowUp: -1, ArrowDown: 1 }[event.key];
    if (!by || !typed.length) return;
    event.preventDefault();
    at = Math.min(typed.length, Math.max(0, at + by));
    $("line").value = typed[at] ?? "";
  };
  $("app").hidden = false;
  draw();
}

if (typeof Worker === "function" && typeof WebAssembly === "object") mount();
else $("no-wasm").hidden = false;
