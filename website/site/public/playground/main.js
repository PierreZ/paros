// The playground: a live cell of five to nine nodes in a web worker (worker.js), its
// picture, the blocks that write `parosctl` lines, and a terminal. Each click
// prints the line that it runs. The cell itself is the libraries of parosd and
// parosctl (crates/support/paros-wasm, "The live cell").
import { FAULTS, TOUR, board, cameFrom, free, ghosts, heard, keep, moves, stateClass, numberOf, ofParos, partOf, partsOn, record, shown, time, word, listed, moveText, cameText, whyMoved, whyText } from "./cell.js";

const $ = (id) => document.getElementById(id);
// The most lines of the terminal: an old line goes when a new one comes.
const LINES = 400;
const WAITS = "The clock is paused: it goes on with Resume.";
// How long a role that moved stays lit, in simulated ms.
const LIT = 15_000;
// The most moves that the picture lists.
const MOVES = 6;
// "Next change" runs the cell as fast as the browser can, and stops when a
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
  // The last answer of `journal status` for each journal, by name.
  answers: new Map(),
  // The roles that moved, the last one first: { at, journal, seat, left, took }, and
  // `why` once an answer of `cell history` came after it.
  moved: [],
  // When each role came to a node: "journal|address|seat" to the time.
  lit: new Map(),
  // The requests that the worker did not answer yet, by id.
  asked: new Map(),
  // The commands that the terminal shows, by the number of the engine.
  commands: new Map(),
  // The node whose panel is open, by its number, or null.
  focus: null,
  // The journals of the cell itself that the visitor opened on the board.
  open: new Set(),
  // Whether the prompt offered a write since the cell formed.
  offered: false,
  // While "Next change" runs: when it began. Else null.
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
  worker.postMessage({ type: "start", seed, nodes: count, history: true });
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
  if (what === "decided" && json.decisions) {
    for (const one of state.moved) if (one.why === undefined) one.why = whyMoved(one, json.decisions);
  }
  if (what === "journal" && !json.error && json.journal) {
    const moved = moves(state.answers.get(json.journal), json);
    for (const one of moved) for (const node of one.took) state.lit.set(`${one.journal}|${node}|${one.seat}`, at);
    // "Last moves" shows the newest few; the board needs each move that is still lit.
    // A swap is two entries and one line, so twice MOVES entries give MOVES lines.
    state.moved = keep([...moved.map((one) => ({ at, ...one })).reverse(), ...state.moved], at, 2 * MOVES, LIT);
    state.answers.set(json.journal, json);
    return moved.length;
  }
  return 0;
}

/** Ends "Next change", and says why in the terminal. */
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

// The terminal shows its last lines; a click shows them all.
const SHORT = 3;
function drawAll() {
  const box = log();
  const n = box.childElementCount;
  const all = $("all-lines");
  all.hidden = n <= SHORT;
  put(all, box.classList.contains("short") ? `All ${n} lines` : `The last ${SHORT} lines`);
}

function add(node) {
  const box = log();
  const atEnd = box.scrollHeight - box.scrollTop - box.clientHeight < 24;
  box.append(node);
  while (box.childElementCount > LINES) box.firstElementChild.remove();
  if (atEnd) box.scrollTop = box.scrollHeight;
  drawAll();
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
  // A button of a node says its node in its label ("Kill: node 2"): the focus stays
  // on that node.
  // A button in the head of a node, or in its panel, finds that node again by its
  // data-node or its label.
  const focused = box.contains(document.activeElement) ? document.activeElement : null;
  const [text, label] = [focused?.textContent, focused?.getAttribute("aria-label") ?? ""];
  const ofNode = (one) => one.closest("[data-node]")?.dataset.node ?? /: node (\d+)$/.exec(one.getAttribute("aria-label") ?? "")?.[1];
  const node = focused ? ofNode(focused) : undefined;
  box.replaceChildren(...build());
  if (!focused) return;
  const buttons = [...box.querySelectorAll("button")];
  const mine = node ? buttons.filter((one) => ofNode(one) === node) : buttons;
  // The same button, or else one of the same kind (a fault, or the name of the node).
  const kind = focused.className;
  (mine.find((one) => one.textContent === text) ?? mine.find((one) => one.className === kind) ?? mine[0] ?? buttons[0])?.focus({ preventScroll: true });
}

const STATE = { up: ["● up", "done"], starting: ["◌ starting", ""], down: ["✕ down", "gap"] };
const GLYPH = { up: "●", down: "✕" };

/** The fault buttons of one node. `data` names the attribute that says the fault. */
function faultsOf(node, acts, data = "fault") {
  const mine = acts.filter((one) => one.node === node.node).map((one) => one.fault);
  return Object.entries(FAULTS).filter(([fault]) => mine.includes(fault)).map(([fault, text]) => {
    const button = el("button", { type: "button", textContent: text });
    button.dataset[data] = fault;
    button.setAttribute("aria-label", `${text}: node ${node.node}`);
    button.onclick = () => act({ fault, node: node.node });
    return button;
  });
}

/**
 * What the board shows now: a head for each node, the controller of the cell, and
 * one block for each journal (cell.js `board`), with the places that a role took a
 * short time ago lit, and the places that it left marked with where it went.
 */
function boardNow() {
  const now = nodes();
  const count = now.length || Number($("count").value);
  const { acts, controllerNode } = view();
  const at = state.step?.now_ms ?? 0;
  const lit = (journal, address, seats) => seats.some((seat) => at - (state.lit.get(`${journal}|${address}|${seat}`) ?? -LIT) < LIT);
  const gone = ghosts(state.moved, at, LIT, now);
  // A cell that stopped holds no journal any more.
  const blocks = (state.phase === "runs" ? board(now, state.answers) : []).map((block) => ({
    ...block,
    rows: block.rows.map((row) => ({
      ...row,
      places: row.places.map((place, n) => (place
        ? { ...place, lit: lit(block.journal, now[n].address, place.seats) }
        : { gone: gone.get(`${block.journal}|${row.kind}|${now[n].address}`) ?? null })),
    })),
  }));
  // The health of each journal comes from `cell status`. A journal whose
  // roles nobody can say keeps its head row, with its health.
  const told = new Map(journals().map((one) => [one.journal, one.state]));
  for (const block of blocks) block.state = told.get(block.journal) ?? block.state;
  for (const [journal, health] of told) {
    if (blocks.some((block) => block.journal === journal)) continue;
    const { title, short, rank } = partOf(journal);
    const at = blocks.findIndex((block) => partOf(block.journal).rank > rank);
    blocks.splice(at < 0 ? blocks.length : at, 0, { journal, part: title, short, state: health, rows: [] });
  }
  const heads = Array.from({ length: count }, (_, n) => now[n] ?? null);
  return { heads, blocks, controllerNode, acts, known: Boolean(state.cell) };
}

function headOf(node, number, { controllerNode }) {
  if (!node) return el("th", { className: "node off", scope: "col" }, el("b", {}, el("span", { className: "word", textContent: "Node " }), String(number)));
  const leads = controllerNode === node.node;
  const pick = el("button", { type: "button", className: "pick", title: `${node.address}: all that this node holds, and its faults` },
    el("span", { className: "word", textContent: "Node " }), el("b", { textContent: String(node.node) }), " ",
    el("span", { className: `glyph ${node.state}`, textContent: GLYPH[node.state] ?? "◌" }));
  pick.setAttribute("aria-label", `Node ${node.node}, ${node.state}${node.cut ? ", cut" : ""}: all that it holds`);
  pick.setAttribute("aria-expanded", String(state.focus === node.node));
  pick.onclick = () => { state.focus = state.focus === node.node ? null : node.node; draw(); };
  if (leads) pick.append(" ", el("span", { className: "leads", textContent: "★", title: "The controller of the cell" }));
  if (node.cut) pick.append(" ", el("span", { className: "cut", textContent: "✂", title: "Cut from the network" }));
  const th = el("th", { className: `node ${node.state}${node.cut ? " cut" : ""}${state.focus === node.node ? " focus" : ""}`, scope: "col" }, pick);
  th.dataset.node = String(node.node);
  return th;
}

/** The next node that is off and that Start can add, or null. While the Start of
 * one waits, the button waits too, so that a second click adds no other node. */
function nextNode() {
  const { acts } = view();
  const first = world().find((node) => node.state === "off");
  return first && acts.some((one) => one.fault === "start" && one.node === first.node) ? first : null;
}

const KIND_NAME = { "proxy leader": "proxy leader", controller: "journal controller" };

function drawBoard() {
  const box = $("nodes");
  const now = boardNow();
  const next = nextNode();
  const known = !view().old && !state.silent;
  const waits = (journal) => (known ? (state.answers.get(journal)?.issues ?? []).map((issue) => issue.message) : []);
  redraw(box, [now, state.focus, [...state.open], next?.node ?? null, known, now.blocks.map((block) => waits(block.journal))], () => {
    const { heads, blocks } = now;
    const span = heads.length + 1;
    const add = el("th", { className: "add", scope: "col" });
    if (next) {
      const button = el("button", { type: "button", className: "add-node", textContent: `+${next.node}`, title: "Add a node: it joins the cell with an empty disk, as a new machine" });
      button.setAttribute("aria-label", `Add node ${next.node}`);
      button.onclick = () => act({ fault: "start", node: next.node });
      add.append(button);
    }
    const head = el("tr", {}, el("th", { className: "label", scope: "col", textContent: "" }), ...heads.map((node, n) => headOf(node, n + 1, now)), add);
    const groups = [];
    for (const block of blocks) {
      // A journal of the cell itself is one closed row until it is opened.
      const open = !ofParos(block.journal) || state.open.has(block.journal);
      const words = [el("span", { className: "part", textContent: block.part }), " ", el("span", { className: "name", textContent: block.short })];
      // Only a journal of the cell folds; the name of another one is text.
      const name = ofParos(block.journal)
        ? el("button", { type: "button", className: "jname", title: block.journal }, open ? "▾ " : "▸ ", ...words)
        : el("span", { className: "jname", title: block.journal }, ...words);
      if (ofParos(block.journal)) {
        name.setAttribute("aria-expanded", String(open));
        name.onclick = () => {
          if (state.open.has(block.journal)) state.open.delete(block.journal);
          else state.open.add(block.journal);
          draw();
        };
      }
      const says = known ? chip(block.state, HEALTH[block.state]) : chip("not known now");
      // A closed row keeps what its controllers wait for in its title.
      const titleCell = el("th", { scope: "rowgroup" }, name, " ", says, ...(open ? waits(block.journal).map((why) => el("span", { className: "waits", textContent: why })) : []));
      if (!open && waits(block.journal).length) name.title = `${block.journal}: ${waits(block.journal).join(" ")}`;
      const title = el("tr", { className: `jhead${open ? "" : " closed"}` }, titleCell);
      if (open) titleCell.colSpan = span;
      else {
        // One mark for each node: whether it holds a role of the journal.
        title.append(...heads.map((node, n) => {
          const here = block.rows.map((row) => row.places[n]).filter((place) => place?.mark);
          const td = el("td", { className: here.length ? `place ${stateClass(here[0].state)}` : "" , textContent: here.length ? (here[0].state === "up" ? "●" : here[0].state === "down" ? "✕" : "?") : "" });
          if (here.length) {
            td.title = `node ${node.node} holds ${here.length} kind(s) of role of ${block.journal}: ${here[0].state}`;
            td.setAttribute("aria-label", td.title);
          }
          return td;
        }), el("td"));
      }
      title.dataset.journal = block.journal;
      const rows = (open ? block.rows : []).map((row) => {
        const name = KIND_NAME[row.kind] ?? row.kind;
        const tr = el("tr", {}, el("th", { scope: "row", textContent: name }),
          ...row.places.map((place, n) => {
            const node = heads[n].node;
            if (!place.mark) {
              const td = el("td", { className: place.gone ? "gone" : "", textContent: place.gone ?? "" });
              if (place.gone) {
                const to = place.gone === "→ gone" ? "no node" : `node ${place.gone.slice(1)}`;
                td.setAttribute("aria-label", `the ${name} left node ${node} for ${to}`);
                td.title = td.getAttribute("aria-label");
              }
              return td;
            }
            // Only a role that runs shows its mark; a down node shows ✕, and any other state ?.
            const text = place.state === "up" ? place.mark : place.state === "down" ? "✕" : "?";
            const said = `${place.seats.join(" and ")} on node ${node}: ${place.state}${place.lit ? ", came a short time ago" : ""}`;
            const td = el("td", {
              className: `place ${stateClass(place.state)}${place.spare ? " spare" : ""}${place.lit ? " lit" : ""}`,
              textContent: text,
              title: said,
            });
            td.setAttribute("aria-label", said);
            td.dataset.node = String(node);
            return td;
          }), el("td"));
        Object.assign(tr.dataset, { journal: block.journal, role: row.kind });
        return tr;
      });
      groups.push(el("tbody", {}, title, ...rows));
    }
    const caption = el("caption", { className: "visually-hidden", textContent: "Where each role of each journal runs: a column for each node, a row for each kind of role" });
    return [el("table", { className: "board" }, caption, el("thead", {}, head), ...groups)];
  });
}

/** All that one node holds, in words: one table for each journal, by part. */
function drawPanel() {
  const box = $("node-panel");
  const node = nodes().find((one) => one.node === state.focus) ?? null;
  const parts = node ? partsOn(node, state.answers) : [];
  const { acts, controllerNode } = view();
  const where = (addresses) => addresses.map((address) => `node ${numberOf(address, nodes()) ?? address}`).join(", ");
  const came = (journal, seat) => cameFrom(state.moved, journal, seat, node.address);
  const seen = node ? [node, parts, controllerNode === node.node, acts.filter((one) => one.node === node.node), state.moved.filter((one) => one.took.includes(node.address))] : null;
  redraw(box, [seen, state.phase], () => {
    if (state.phase !== "runs") return [];
    if (!node) return [];
    const count = parts.reduce((all, part) => all + part.journals.reduce((sum, one) => sum + one.roles.length, 0), 0);
    const journalCount = parts.reduce((all, part) => all + part.journals.length, 0);
    const title = el("h3", { className: "label", textContent: `Node ${node.node} · ${node.address}${node.disks > 1 ? ` · disk ${node.disks}` : ""}` });
    const sum = el("p", { textContent: `It holds ${count} role${count === 1 ? "" : "s"} in ${journalCount} journal${journalCount === 1 ? "" : "s"}.` });
    if (controllerNode === node.node) sum.prepend("★ It runs the controller of the cell. ");
    const tables = parts.map((part) => el("section", { className: "part" }, el("h4", { textContent: part.title }),
      ...part.journals.map((one) => el("table", { className: "holds" },
        el("caption", { textContent: one.short, title: one.journal }),
        el("tbody", {}, ...one.roles.map((role) => {
          const moved = came(one.journal, role.seat);
          return el("tr", {}, el("th", { scope: "row", textContent: role.text.replace(/^(spare )?controller$/, "$1journal controller") }),
            el("td", { className: role.state, textContent: `${GLYPH[role.state] ?? "?"} ${role.state}` }),
            el("td", { className: "aside", textContent: cameText(moved, where, moved && time(moved.at)) }));
        }))))));
    return [title, sum, el("div", { className: "faults" }, ...faultsOf(node, acts, "act")), ...tables];
  });
}

function drawPicture() {
  drawBoard();
  drawPanel();
  const now = nodes();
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
  const where = (addresses) => addresses.map((address) => `node ${numberOf(address, now) ?? address}`).join(", ");
  const shown = listed(state.moved, MOVES);
  put($("moves-count"), `${state.moved.length} move${state.moved.length === 1 ? "" : "s"}`);
  const why = shown.map((one) => whyText(one.why, where));
  redraw($("moves"), [shown, why], () => shown.map((one, n) => el("li", {},
    el("span", { className: "at", textContent: time(one.at) }), " ",
    `${ofParos(one.journal) ? partOf(one.journal).short : one.journal}: ${moveText(one, where)}${why[n] && `, ${why[n]}`}`)));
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
  { id: "status-cell", parts: ["cell status"] },
  { id: "status-journal", parts: ["journal status", journal] },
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
  put($("rush"), rushing ? "■ Stop" : "⏭ Next change");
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
    // When the cell forms, the prompt offers a write rather than the init, once.
    if (state.cell && !state.offered) {
      state.offered = true;
      if ($("command").value === "init") choose("write");
    }
  });
}

// The words of a block, for the list of commands: "journal write ‹Journal› ‹Record›".
const labelOf = (spec) => spec.parts.map((part) => (typeof part === "string" ? part.replaceAll("/", "").trim() : `‹${part.label}›`)).filter(Boolean).join(" ");
const LINE = "line";

/** Shows the block of the chosen command, or the free line. */
function choose(id) {
  $("command").value = id;
  for (const one of mounted) one.block.hidden = one.spec.id !== id;
  $("terminal").hidden = id !== LINE;
}

function mount() {
  $("blocks").replaceChildren(...mounted.map((one) => one.block));
  $("command").replaceChildren(...mounted.map((one) => el("option", { value: one.spec.id, textContent: labelOf(one.spec) })),
    el("option", { value: LINE, textContent: "type a line…" }));
  $("command").onchange = () => {
    choose($("command").value);
    (($("command").value === LINE ? $("line") : mounted.find((one) => !one.block.hidden)?.block.querySelector(".field, .go")))?.focus();
  };
  choose("init");
  $("all-lines").onclick = () => { log().classList.toggle("short"); drawAll(); };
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
