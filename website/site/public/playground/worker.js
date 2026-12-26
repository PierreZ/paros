// The live cell, off the page's thread: the bundle paros_cell
// (crates/support/paros-wasm, "The live cell"). One worker is one cell. A new
// cell is a new worker, so nothing of a cell that failed stays.
//
// From the page:
//   {type: "start", seed}         loads the bundle and starts the nodes
//   {type: "ask", id, request}    a `Request` of the engine
//   {type: "speed", value}        simulated ms for each real ms
//   {type: "pause", value}        stops the clock, or lets it go on
//   {type: "pick", journal}       the journal that the picture shows
// To the page:
//   {type: "started"}
//   {type: "reply", id, reply}
//   {type: "went", step, rate, full}  one step: what was printed, the nodes, the
//                                 acts; `full`: no command is left for the picture
//   {type: "saw", what, at, json} an answer for the picture, asked at the time `at`
//   {type: "follows", journal}    the journal of the picture changed
//   {type: "failed", message}     no step follows
//
// Only clicks cross to the cell. The picture asks its questions at fixed simulated
// times, so the same seed and the same clicks at the same times give the same run.
import { lookAt } from "./cell.js";
import init, { Live } from "./wasm/paros_cell.js";

// The simulated time of one step. It is the same at each speed, so the speed
// changes no reply.
const STEP_MS = 100;
// The simulated time between two rounds of questions for the picture.
const LOOK_MS = 1000;

let live = null;
let speed = 1;
let paused = false;
let timer = null;
// The start of the time that `rate` measures, and what went since then.
let since = { real: 0, simulated: 0 };
let rate = null;

const send = (message) => self.postMessage(message);

function ask(request) {
  return JSON.parse(live.ask(JSON.stringify(request)));
}

// ---- the picture: read-only commands of parosctl, one at a time ----

const look = { journal: null, picked: false, round: [], command: null, what: null, at: 0, text: "", next: 0, full: false };

function questions() {
  const round = [["tenants", "tenant list"], ["cell", "status cell"]];
  if (look.journal) round.push(["journal", `status journal ${look.journal}`]);
  return round;
}

/** Shows `journal` from now on. What was asked for another one is dropped. */
function follow(journal) {
  if (journal === look.journal) return;
  look.journal = journal;
  look.round = look.round.filter(([what]) => what !== "journal");
  look.next = 0;
  send({ type: "follows", journal });
}

/** Takes what the picture asked out of `step`, and asks the next question. */
function watch(step) {
  if (look.command !== null) {
    const mine = (one) => one.command === look.command;
    for (const one of step.printed.filter(mine)) look.text += one.text;
    step.printed = step.printed.filter((one) => !mine(one));
    step.exits = step.exits.filter((one) => !mine(one));
    const runs = step.commands.includes(look.command);
    step.commands = step.commands.filter((one) => one !== look.command);
    if (runs) return;
    let json = null;
    // An answer that was stopped halfway is no answer.
    try { json = JSON.parse(look.text); } catch { /* the next round asks again */ }
    look.command = null;
    const other = look.what === "journal" && json?.journal && json.journal !== look.journal;
    if (json && !other) send({ type: "saw", what: look.what, at: look.at, json });
    if (!look.round.length && !other) look.next = step.now_ms + LOOK_MS;
    // An answer that does not know every journal moves the picture nowhere.
    if (look.what === "cell" && json?.cell && json.every_journal_is_known) follow(lookAt(look.journal, json.journals, look.picked));
  }
  if (!look.round.length) {
    if (step.now_ms < look.next) return;
    look.round = questions();
  }
  const [what, line] = look.round.shift();
  const reply = ask({ ask: "run", line: `${line} --json --timeout 10` });
  // With no room for one more command, the picture waits for the next step.
  look.full = reply.reply !== "runs";
  if (look.full) { look.round = []; return; }
  Object.assign(look, { command: reply.command, what, at: step.now_ms, text: "" });
}

// ---- the clock ----

function tick() {
  timer = null;
  if (paused || !live) return;
  const started = performance.now();
  try {
    const step = ask({ ask: "advance", ms: STEP_MS });
    if (step.ended !== null) return fail(step.ended);
    watch(step);
    since.simulated += STEP_MS;
    const real = started - since.real;
    if (real >= 1000) {
      rate = since.simulated / real;
      since = { real: started, simulated: 0 };
    }
    send({ type: "went", step, rate, full: look.full });
  } catch (error) {
    return fail(String(error));
  }
  // A slow device slows the clock of the cell: nothing is caught up.
  const rest = STEP_MS / speed - (performance.now() - started);
  timer = setTimeout(tick, Math.max(0, rest));
}

function go() {
  since = { real: performance.now(), simulated: 0 };
  if (timer === null) timer = setTimeout(tick, 0);
}

function fail(message) {
  live = null;
  send({ type: "failed", message });
}

self.onmessage = async ({ data }) => {
  try {
    if (data.type === "start") {
      await init();
      live = new Live(BigInt(data.seed));
      send({ type: "started" });
      go();
    } else if (data.type === "ask") {
      if (live) send({ type: "reply", id: data.id, reply: ask(data.request) });
    } else if (data.type === "speed") {
      speed = data.value;
      if (live) go();
    } else if (data.type === "pause") {
      paused = data.value;
      if (live && !paused) go();
    } else if (data.type === "pick") {
      look.picked = true;
      follow(data.journal);
    }
  } catch (error) {
    fail(String(error));
  }
};
