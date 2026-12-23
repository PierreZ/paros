// The pure part of the paper walkthroughs (src/papers.ts has the types and the
// registry): the fold of the ops of a scene, and the checks that fail the
// build. `frames` runs at build time, so public/paper.js gets the drawing of
// each step ready to show and holds no second fold.
import { measure } from "./words.mjs";

/** The kinds of an actor: the short tag that its box shows. */
export const KINDS = {
  client: "CL", proposer: "PR", leader: "LD", acceptor: "AC", matchmaker: "MM", replica: "RE",
  "proxy-leader": "PL", batcher: "BA", unbatcher: "UB", reader: "RD", reconfigurer: "RC", learner: "LN",
  // One box that is proposer, acceptor and learner.
  server: "SV",
  // S-Paxos: who spreads the commands, and who keeps the ids that are stable.
  disseminator: "DI", stabilizer: "ST",
  // A neutral box, with no tag.
  log: "",
};
/** The states of a mark: its glyph, so that a colour is never the only mark.
 * `down` is a dead process and `wrong` a rule that is broken: both are red. */
export const STATES = { idle: "", chosen: "✓", voted: "●", down: "✕", retired: "–", new: "+", quorum: "■", hot: "!", wrong: "✗" };
/** The glyphs of the lit sets of a scene, in the order of their first `lit`. */
export const SET_GLYPHS = ["◆", "▲", "▼", "◇"];
export const CELL_STATES = ["chosen", "pending", "empty", "hole", "executed", "faulty"];
/** The glyph after the text of a cell: `executed` has the green of `chosen`, and
 * `faulty` (a damaged entry: its checksum does not agree) the colour of a fault. */
export const CELL_GLYPHS = { executed: "»", faulty: "≠" };

/** The limits of a scene: what stays legible on a phone. */
export const MAX_COLS = 6;
export const MAX_ROWS = 5;
export const MAX_SAY_WORDS = 40;
export const MAX_SAY_SENTENCES = 2;
/** A label of a message, a span or a meter stays on one line. */
export const MAX_LABEL = 40;
export const MAX_BARS = 10;
export const MAX_LINES = 5;
export const MAX_RULES = 3;
export const MAX_LANES = 6;

const list = (x) => (Array.isArray(x) ? x : [x]);

/** Whether a span has no end until a `close`. */
const isOpen = (span) => !!span.open || span.to == null;
/** The name of a link of a timeline in the drawing. No id of a span has a space in it. */
const linkId = (o) => `${o.from} ${o.to}`;

/** The kind of a scene: "stage" (the default), "chart" or "timeline". */
export const kindOf = (scene) => scene.kind ?? "stage";

// ---- the folds: one for each kind of scene, from an op to the next drawing ----

/** A copy of a drawing, one level deep: the fold never changes the one before. */
const copy = (state) => Object.fromEntries(Object.entries(state).map(([k, v]) => [k, { ...v }]));
const hiddenOf = (items) => Object.fromEntries(items.filter((x) => x.hidden).map((x) => [x.id, true]));

const FOLDS = {
  stage: {
    start: (scene) => ({ hidden: hiddenOf([...scene.actors, ...(scene.groups ?? [])]), lines: {}, marks: {}, slots: {}, titles: {}, lit: {}, meters: {} }),
    op(s, o) {
      if (o.op === "set") s.lines[o.id] = o.lines;
      else if (o.op === "mark") s.marks[o.id] = o.state;
      else if (o.op === "slots") s.slots[o.id] = o.cells;
      else if (o.op === "title") s.titles[o.id] = o.title;
      else if (o.op === "meter") {
        if (o.value === null) delete s.meters[o.id];
        else s.meters[o.id] = { value: Math.min(1, o.value), label: o.label };
      }
      else if (o.op === "lit") {
        if (o.ids) s.lit[o.set] = { ids: o.ids, title: o.title ?? s.lit[o.set]?.title ?? o.set };
        else delete s.lit[o.set];
      }
    },
  },
  // Every bar, line and rule is hidden until its `show`.
  chart: {
    start: (scene) => ({ hidden: hiddenOf([...(scene.bars ?? []), ...(scene.lines ?? []), ...(scene.rules ?? [])].map((x) => ({ id: x.id, hidden: true }))), points: {} }),
    op(s, o) {
      if (o.op === "point") s.points[o.line] = { ...s.points[o.line], [o.at]: o.note ?? "" };
    },
  },
  timeline: {
    start: (scene) => ({ hidden: hiddenOf([...scene.lanes, ...scene.spans]), marks: {}, pins: {}, links: {}, ends: {} }),
    op(s, o) {
      if (o.op === "mark") s.marks[o.id] = o.state;
      else if (o.op === "pin") s.pins[o.id] = [...(s.pins[o.id] ?? []).filter((p) => p.at !== o.at), { at: o.at, label: o.label }];
      else if (o.op === "unpin") s.pins[o.id] = (s.pins[o.id] ?? []).filter((p) => p.at !== o.at);
      else if (o.op === "link") s.links[linkId(o)] = { from: o.from, to: o.to, label: o.label ?? "" };
      else if (o.op === "unlink") delete s.links[linkId(o)];
      else if (o.op === "close") s.ends[o.id] = o.to;
    },
  },
};

/** The drawing before the first step: tables by id (`hidden`, and those of the kind). */
export const start = (scene) => FOLDS[kindOf(scene)].start(scene);

/** The drawing after `ops`; `state` does not change. */
export function apply(state, ops = [], kind = "stage") {
  const s = copy(state);
  for (const o of ops) {
    if (o.op === "show") for (const id of list(o.id)) delete s.hidden[id];
    else if (o.op === "hide") for (const id of list(o.id)) s.hidden[id] = true;
    else FOLDS[kind].op(s, o);
  }
  return s;
}

/**
 * The scene as the player reads it: the drawing before the first step, then
 * for each step its caption (the one before when it has none), its messages
 * (one for each receiver) and the drawing at its end. The other fields of the
 * scene stay; a stage also gets `sets`, the glyph of each lit set, and each span
 * of a timeline gets `open`.
 */
export function frames(scene) {
  const kind = kindOf(scene);
  let state = start(scene), say = "";
  const steps = scene.steps.map((step) => {
    say = step.say ?? say;
    state = apply(state, step.do, kind);
    const msgs = (step.do ?? []).filter((o) => o.op === "msg")
      .flatMap((o) => list(o.to).map((to) => ({ from: o.from, to, label: o.label, lost: !!o.lost, ...(o.dashed && { dashed: true }) })));
    return { say, msgs, state };
  });
  const out = { ...scene, kind, start: start(scene), steps };
  if (kind === "timeline") out.spans = scene.spans.map((s) => ({ ...s, open: isOpen(s) }));
  if (kind === "stage") {
    out.groups = scene.groups ?? [];
    const sets = new Set(scene.steps.flatMap((step) => (step.do ?? []).filter((o) => o.op === "lit").map((o) => o.set)));
    out.sets = Object.fromEntries([...sets].map((id, k) => [id, SET_GLYPHS[k]]));
  }
  return out;
}

// ---- the shape: the fields that each thing may have (src/papers.ts has the
// types). The build runs no type check, so a field with a wrong name would be
// ignored in silence. ----

const MARK = ["id", "state"], IDS = ["id"];
/** The ops of each kind of scene, with their fields. */
const OPS = {
  stage: {
    msg: ["from", "to", "label", "lost", "dashed"], set: ["id", "lines"], mark: MARK, show: IDS, hide: IDS, slots: ["id", "cells"],
    title: ["id", "title"], lit: ["set", "ids", "title"], meter: ["id", "value", "label"],
  },
  chart: { show: IDS, hide: IDS, point: ["line", "at", "note"] },
  timeline: {
    show: IDS, hide: IDS, mark: MARK, pin: ["id", "at", "label"], unpin: ["id", "at"],
    link: ["from", "to", "label"], unlink: ["from", "to"], close: ["id", "to"],
  },
};
const SCENE = {
  stage: ["grid", "actors", "groups", "marks", "paths"],
  chart: ["unit", "max", "bars", "lines", "rules", "x", "y"],
  timeline: ["lanes", "spans", "ticks", "marks"],
};
/** The fields that are `true` or absent (or `false`). */
const FLAGS = ["hidden", "lost", "dashed", "about", "free", "open", "core"];

/** Fails when `x` has a field that is not in `names`, or a flag that is no boolean. */
function shape(what, x, names, fail) {
  for (const [k, v] of Object.entries(x)) {
    if (!names.includes(k)) fail(`${what}: no field "${k}" (${names.join(", ")})`);
    if (FLAGS.includes(k) && v !== undefined && typeof v !== "boolean") fail(`${what}: the field "${k}" is ${JSON.stringify(v)}, not true or false`);
  }
}

/** Whether a drawing hides `id`: itself, or the lane of a span. */
const hides = (scene, state, id) => !!(state.hidden[id] || state.hidden[scene.spans?.find((s) => s.id === id)?.lane]);

/** Throws at the first rule that the scene breaks. `name` is `<paper>/<scene>`. */
export function checkScene(name, scene) {
  const fail = (why) => { throw new Error(`scene ${name}: ${why}`); };
  if (!scene || typeof scene !== "object") fail("the file has no `export default scene`");
  if (!scene.title) fail("no title");
  const kind = kindOf(scene);
  if (!Object.hasOwn(CHECKS, kind)) fail(`no kind "${kind}" of a scene (${Object.keys(CHECKS).join(", ")})`);
  shape("the scene", scene, ["kind", "title", "steps", ...SCENE[kind]], fail);
  const op = CHECKS[kind](scene, fail);
  if (!scene.steps?.length) fail("no step");
  if (!scene.steps[0].say) fail("the first step has no caption");
  let state = start(scene);
  scene.steps.forEach((step, k) => {
    const wrong = (why) => fail(`step ${k + 1}: ${why}`);
    shape("the step", step, ["say", "do"], wrong);
    if (step.say === undefined && !step.do?.length) wrong("no caption and no op");
    if (step.say !== undefined) checkSay(step.say, wrong);
    for (const o of step.do ?? []) {
      if (!Object.hasOwn(OPS[kind], o.op)) wrong(`no op "${o.op}" in a ${kind} scene`);
      shape(`the op "${o.op}"`, o, ["op", ...OPS[kind][o.op]], wrong);
    }
    const after = apply(state, step.do, kind);
    for (const o of step.do ?? []) op(o, wrong, state, after);
    // What the boxes show at the end of the step is on boxes that the step shows.
    for (const o of step.do ?? []) {
      if (["set", "mark", "slots", "meter"].includes(o.op) && o.state !== "idle" && o.value !== null && hides(scene, after, o.id)) wrong(`the op "${o.op}" of the hidden "${o.id}"`);
    }
    // A set stays lit until its `ids: null`, so a later step cannot hide its actors.
    for (const [set, { ids }] of Object.entries(after.lit ?? {})) {
      for (const id of ids) if (after.hidden[id]) wrong(`the lit set ${set} has the hidden actor "${id}"`);
    }
    state = after;
  });
}

function checkSay(say, wrong) {
  if ((say.match(/`/g) ?? []).length % 2) wrong("a backtick of the caption has no pair");
  const text = say.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const { words, longest } = measure(`<p>${text.replace(/`([^`]*)`/g, "<code>$1</code>")}</p>`);
  if (words < 1) wrong("an empty caption");
  if (words > MAX_SAY_WORDS) wrong(`a caption of ${words} words (at most ${MAX_SAY_WORDS})`);
  if (longest.n > MAX_SAY_SENTENCES) wrong(`a caption of ${longest.n} sentences (at most ${MAX_SAY_SENTENCES})`);
}

/** `unique(id)` for the ids of a scene: each one is a text and is used once. */
function ids(fail) {
  const seen = new Set();
  return (id) => {
    if (!id || seen.has(id)) fail(`the id "${id}" is empty or used twice`);
    seen.add(id);
  };
}
/** The names that a scene gives to its marks. */
function checkMarks(scene, fail) {
  for (const [state, name] of Object.entries(scene.marks ?? {})) {
    if (!STATES[state]) fail(`marks: no state "${state}" with a glyph`);
    if (badLabel(name)) fail(tooLong("name of the mark", name));
  }
}
const number = (x) => typeof x === "number" && Number.isFinite(x);
const badLabel = (x) => !x || x.length > MAX_LABEL;
const tooLong = (what, label) => `the ${what} "${label}" is empty or longer than ${MAX_LABEL} characters`;

// One check for each kind: it checks the parts of the scene, and returns the
// check of an op, whose name and fields are good. `state` is the drawing before
// the step and `after` the one at its end.
const CHECKS = {
  stage(scene, fail) {
    const [cols, rows] = scene.grid ?? [];
    if (!(Number.isInteger(cols) && cols >= 1 && cols <= MAX_COLS && Number.isInteger(rows) && rows >= 1 && rows <= MAX_ROWS)) {
      fail(`the grid is ${JSON.stringify(scene.grid)}, not 1 to ${MAX_COLS} columns and 1 to ${MAX_ROWS} rows`);
    }
    const actors = new Set(), groups = new Set(), places = new Map(), sets = new Set();
    const unique = ids(fail);
    checkMarks(scene, fail);
    if (scene.paths !== undefined && (scene.paths.length !== 2 || scene.paths.some(badLabel))) fail("`paths` is not two short names");
    if (!scene.actors?.length) fail("no actor");
    for (const a of scene.actors) {
      shape(`actor ${a.id}`, a, ["id", "kind", "label", "at", "hidden"], fail);
      unique(a.id);
      actors.add(a.id);
      if (!a.label) fail(`actor ${a.id} has no label`);
      if (!Object.hasOwn(KINDS, a.kind)) fail(`actor ${a.id}: no kind "${a.kind}" (${Object.keys(KINDS).join(", ")})`);
      const [c, r] = a.at ?? [];
      if (!(Number.isInteger(c) && c >= 0 && c < cols && Number.isInteger(r) && r >= 0 && r < rows)) fail(`actor ${a.id}: the place ${JSON.stringify(a.at)} is outside the grid`);
      const place = `${c},${r}`;
      if (places.has(place)) fail(`actors ${places.get(place)} and ${a.id} are both at [${place}]`);
      places.set(place, a.id);
    }
    for (const g of scene.groups ?? []) {
      shape(`group ${g.id}`, g, ["id", "title", "members", "hidden"], fail);
      unique(g.id);
      groups.add(g.id);
      if (!g.title) fail(`group ${g.id} has no title`);
      if (!g.members?.length) fail(`group ${g.id} has no member`);
      for (const m of g.members) if (!actors.has(m)) fail(`group ${g.id}: no actor "${m}"`);
    }
    return (o, wrong, state, after) => {
      const known = (id, ...of) => { if (!of.some((s) => s.has(id))) wrong(`no ${of.map((s) => (s === actors ? "actor" : "group")).join(" or ")} "${id}"`); };
      if (o.op === "msg") {
        if (!list(o.to).length) wrong("a message to nobody");
        for (const id of [o.from, ...list(o.to)]) {
          known(id, actors);
          // The messages fly before the other ops of their step.
          if (state.hidden[id]) wrong(`a message of the hidden actor "${id}" (show it in an earlier step)`);
        }
        if (new Set(list(o.to)).size < list(o.to).length) wrong(`a message from ${o.from} to one receiver twice`);
        if (list(o.to).includes(o.from)) wrong(`a message from ${o.from} to itself`);
        if (badLabel(o.label)) wrong(tooLong("message label", o.label));
      } else if (o.op === "set") {
        known(o.id, actors);
        if (!Array.isArray(o.lines)) wrong(`the lines of ${o.id} are not a list`);
      } else if (o.op === "mark") {
        known(o.id, actors, groups);
        checkState(o, wrong);
      } else if (o.op === "show" || o.op === "hide") {
        for (const id of list(o.id)) known(id, actors, groups);
      } else if (o.op === "slots") {
        known(o.id, actors);
        if (!Array.isArray(o.cells)) wrong(`the cells of ${o.id} are not a list`);
        for (const c of o.cells) {
          shape(`a cell of ${o.id}`, c, ["label", "state"], wrong);
          if (typeof c.label !== "string") wrong(`a cell of ${o.id} has no label ("" is an empty one)`);
          if (c.state !== undefined && !CELL_STATES.includes(c.state)) wrong(`no cell state "${c.state}" (${CELL_STATES.join(", ")})`);
        }
      } else if (o.op === "title") {
        known(o.id, groups);
        if (!o.title) wrong(`the new title of ${o.id} is empty`);
      } else if (o.op === "meter") {
        known(o.id, actors);
        if (o.value === null) return;
        if (!number(o.value) || o.value < 0) wrong(`the meter of ${o.id} has the value ${o.value}, not a number of 0 or more`);
        if (badLabel(o.label)) wrong(tooLong("meter label", o.label));
      } else if (o.op === "lit") {
        if (!o.set) wrong("a lit set has no name");
        sets.add(o.set);
        if (sets.size > SET_GLYPHS.length) wrong(`more than ${SET_GLYPHS.length} lit sets in one scene`);
        if (o.ids === null) {
          if (!state.lit[o.set]) wrong(`no lit set "${o.set}" to turn off`);
          return;
        }
        if (!o.ids?.length) wrong(`the lit set ${o.set} has no actor (ids: null turns it off)`);
        for (const id of o.ids) known(id, actors);
      }
    };
  },

  chart(scene, fail) {
    const bars = scene.bars ?? [], lines = scene.lines ?? [], rules = scene.rules ?? [], unique = ids(fail);
    if (!number(scene.max) || scene.max <= 0) fail(`the max is ${scene.max}, not a number above 0`);
    if (typeof scene.unit !== "string") fail("a chart has a unit (a text)");
    if (!bars.length && !lines.length) fail("no bar and no line");
    if (bars.length > MAX_BARS) fail(`${bars.length} bars (at most ${MAX_BARS})`);
    if (lines.length > MAX_LINES) fail(`${lines.length} lines (at most ${MAX_LINES})`);
    if (rules.length > MAX_RULES) fail(`${rules.length} rules (at most ${MAX_RULES})`);
    if (rules.length && !lines.length) fail("a rule needs the axes of the lines");
    const value = (id, v) => { if (!number(v) || v < 0 || v > scene.max) fail(`${id}: the value ${v} is not a number from 0 to the max ${scene.max}`); };
    for (const b of bars) {
      shape(`bar ${b.id}`, b, ["id", "label", "value", "note", "about"], fail);
      unique(b.id);
      if (badLabel(b.label)) fail(tooLong("bar label", b.label));
      value(b.id, b.value);
    }
    for (const l of lines) {
      shape(`line ${l.id}`, l, ["id", "name", "points", "free"], fail);
      unique(l.id);
      if (badLabel(l.name)) fail(tooLong("line name", l.name));
      if (!(l.points?.length >= 2)) fail(`the line ${l.id} has less than two points`);
      l.points.forEach(([x, y], k) => {
        if (!number(x) || (k && !l.free && x <= l.points[k - 1][0])) fail(`the line ${l.id}: x does not grow at point ${k}`);
        value(l.id, y);
      });
    }
    for (const r of rules) {
      shape(`rule ${r.id}`, r, ["id", "label", "value"], fail);
      unique(r.id);
      if (badLabel(r.label)) fail(tooLong("rule label", r.label));
      value(r.id, r.value);
    }
    const all = [...bars, ...lines, ...rules];
    const shown = new Set((scene.steps ?? []).flatMap((s) => (s.do ?? []).filter((o) => o.op === "show").flatMap((o) => list(o.id))));
    for (const x of all) if (!shown.has(x.id)) fail(`no step shows "${x.id}" (a bar, a line or a rule is hidden until a step shows it)`);
    return (o, wrong, state, after) => {
      if (o.op === "show" || o.op === "hide") {
        for (const id of list(o.id)) if (!all.some((x) => x.id === id)) wrong(`no bar or line "${id}"`);
      } else if (o.op === "point") {
        const l = lines.find((x) => x.id === o.line);
        if (!l) wrong(`no line "${o.line}"`);
        if (!l.points[o.at]) wrong(`the line ${o.line} has no point ${o.at} (0 to ${l.points.length - 1})`);
        if (after.hidden[o.line]) wrong(`a point on the hidden line "${o.line}"`);
        if (o.note !== undefined && badLabel(o.note)) wrong(tooLong("note", o.note));
      }
    };
  },

  timeline(scene, fail) {
    const unique = ids(fail), lanes = new Set(), spans = new Map();
    checkMarks(scene, fail);
    if (!scene.lanes?.length || scene.lanes.length > MAX_LANES) fail(`${scene.lanes?.length ?? 0} lanes, not 1 to ${MAX_LANES}`);
    for (const l of scene.lanes) {
      shape(`lane ${l.id}`, l, ["id", "label", "hidden"], fail);
      unique(l.id);
      lanes.add(l.id);
      if (badLabel(l.label)) fail(tooLong("lane label", l.label));
    }
    if (!scene.spans?.length) fail("no span");
    for (const s of scene.spans) {
      shape(`span ${s.id}`, s, ["id", "lane", "from", "to", "open", "label", "hidden"], fail);
      unique(s.id);
      spans.set(s.id, s);
      if (!lanes.has(s.lane)) fail(`span ${s.id}: no lane "${s.lane}"`);
      if (/\s/.test(s.id)) fail(`the id "${s.id}" of a span has a space`);
      // An open span has no end; a `to` beside `open: true` is not drawn.
      if (!number(s.from) || (!isOpen(s) && (!number(s.to) || s.from > s.to))) fail(`span ${s.id}: from ${s.from} to ${s.to} is not a time`);
      if (badLabel(s.label)) fail(tooLong("span label", s.label));
    }
    for (const t of scene.ticks ?? []) {
      shape("a tick", t, ["at", "label"], fail);
      if (!number(t.at) || badLabel(t.label)) fail(`the tick "${t.label}" at ${t.at} has no time or no short label`);
    }
    return (o, wrong, state, after) => {
      const off = (id) => hides(scene, after, id);
      if (o.op === "link" || o.op === "unlink") {
        for (const id of [o.from, o.to]) if (!spans.has(id)) wrong(`no span "${id}"`);
        if (o.op === "unlink") {
          if (!state.links[linkId(o)]) wrong(`no link from ${o.from} to ${o.to} to remove`);
          return;
        }
        if (o.from === o.to) wrong(`a link from ${o.from} to itself`);
        for (const id of [o.from, o.to]) if (off(id)) wrong(`a link of the hidden span "${id}"`);
        if (isOpen(spans.get(o.from)) && after.ends[o.from] === undefined) wrong(`a link from the open span "${o.from}", which has no end (close it first)`);
        if (o.label !== undefined && badLabel(o.label)) wrong(tooLong("link label", o.label));
        return;
      }
      const lane = o.op === "show" || o.op === "hide";
      for (const id of list(o.id)) if (!spans.has(id) && !(lane && lanes.has(id))) wrong(`no span${lane ? " or lane" : ""} "${id}"`);
      if (o.op === "mark") checkState(o, wrong);
      if (o.op === "pin") {
        const s = spans.get(o.id), end = after.ends[o.id] ?? (isOpen(s) ? Infinity : s.to);
        if (!number(o.at) || o.at < s.from || o.at > end) wrong(`the pin at ${o.at} is not on the span ${o.id} (${s.from} to ${end})`);
        if (off(o.id)) wrong(`a pin on the hidden span "${o.id}"`);
        if (badLabel(o.label)) wrong(tooLong("pin label", o.label));
      }
      if (o.op === "unpin" && !state.pins[o.id]?.some((p) => p.at === o.at)) wrong(`no pin at ${o.at} on the span ${o.id} to remove`);
      if (o.op === "close") {
        const s = spans.get(o.id);
        if (!isOpen(s)) wrong(`the span ${o.id} is not open`);
        if (!number(o.to) || o.to < s.from) wrong(`the span ${o.id} cannot end at ${o.to}`);
        const pin = after.pins[o.id]?.find((p) => p.at > o.to);
        if (pin) wrong(`the span ${o.id} ends at ${o.to}, before its pin at ${pin.at}`);
      }
    };
  },
};
function checkState(o, wrong) {
  if (!Object.hasOwn(STATES, o.state)) wrong(`no state "${o.state}" (${Object.keys(STATES).join(", ")})`);
}

// ---- the course: the parts in order ----

/** The count of parts of the course. A branch can hold fewer of them. */
export const COURSE = 5;

/** The papers that a part reads: its `sources`, or its own top-level fields. */
export const sourcesOf = (p) => p.sources ?? [{ title: p.title, authors: p.authors, year: p.year, link: p.link }];

/**
 * The parts of the course in order (`order`, then the year, then the slug), each
 * with its number: its `order`, or the one after the part before.
 */
export function inOrder(papers) {
  const year = (p) => p.year ?? Math.min(...sourcesOf(p).map((s) => s.year));
  let n = 0;
  return [...papers]
    .sort((a, b) => (a.order ?? Infinity) - (b.order ?? Infinity) || year(a) - year(b) || a.slug.localeCompare(b.slug))
    .map((paper) => ({ paper, n: (n = paper.order ?? n + 1) }));
}

/** The topics in runs with one `part`: [{ part, topics: [[topic, n]] }], n from 1. */
export function byPart(topics) {
  const out = [];
  topics.forEach((t, k) => {
    if (!out.length || out.at(-1).part !== t.part) out.push({ part: t.part, topics: [] });
    out.at(-1).topics.push([t, k + 1]);
  });
  return out;
}

/** The chapter of topic `k` (from 0): { part, topics: [[topic, n]], n }, with `n`
 * its place in the chapter, from 1. A topic with no `part` has none (undefined). */
export function chapterOf(topics, k) {
  const c = topics[k].part && byPart(topics).find((g) => g.topics.some(([, n]) => n === k + 1));
  return c ? { ...c, n: c.topics.findIndex(([, n]) => n === k + 1) + 1 } : undefined;
}

/** The short path: the core topics of all parts (`inOrder`), in the order of the course. */
export const corePath = (parts) => parts.flatMap(({ paper, n }) => paper.topics.filter((t) => t.core).map((topic) => ({ paper, topic, n })));
/** The core topic after `topic` in the course, or undefined. */
export function nextCore(parts, topic) {
  const path = corePath(parts), k = path.findIndex((x) => x.topic === topic);
  return k < 0 ? undefined : path[k + 1];
}

/**
 * What a page file names: { paper, topic, scenes } of its front matter, and the
 * scenes of its `data-scene` elements in `placed`.
 */
export function readPage(source) {
  const front = /^---\r?\n([\s\S]*?)\r?\n---/.exec(source)?.[1] ?? "";
  const field = (name) => new RegExp(`^${name}:\\s*(.*?)\\s*$`, "m").exec(front)?.[1].replace(/^(["'])(.*)\1$/, "$2") ?? "";
  return {
    paper: field("paper"), topic: field("topic"), scenes: field("scenes").split(/\s+/).filter(Boolean),
    placed: [...source.matchAll(/<div\b[^>]*\bdata-scene="([^"]*)"/g)].map((m) => m[1]),
  };
}

/** The box that says what paros does with the idea of the page: each page has it,
 * as this box or as a section "## In paros". */
export const IN_PAROS = '<aside class="callout" data-tag="In paros">';
const inParos = (source) => source.includes(IN_PAROS) || /^## In paros\s*$/m.test(source);

/**
 * Throws when the papers, the pages and the scenes do not agree. `papers` is
 * the descriptors by file name, `pages` the sources of the pages by
 * `<paper>/<topic>`, `scenes` the scenes by `<paper>/<scene>`.
 */
export function checkPapers(papers, pages, scenes) {
  const fail = (why) => { throw new Error(`papers: ${why}`); };
  const topics = new Set(), orders = new Map();
  for (const [file, p] of Object.entries(papers)) {
    if (!p) fail(`src/papers/${file}.ts has no \`export default\``);
    shape(file, p, ["slug", "title", "order", "authors", "year", "link", "sources", "sections", "topics"], fail);
    for (const s of p.sources ?? []) shape(`a source of ${file}`, s, ["title", "authors", "year", "link"], fail);
    if (p.slug !== file) fail(`src/papers/${file}.ts has the slug "${p.slug}"`);
    if (p.order !== undefined) {
      if (!Number.isInteger(p.order) || p.order < 1) fail(`${file}: the order ${p.order} is not 1 or more`);
      if (orders.has(p.order)) fail(`${orders.get(p.order)} and ${file} both have the order ${p.order}`);
      orders.set(p.order, file);
    }
    if (!p.title || !sourcesOf(p).length || sourcesOf(p).some((s) => !(s.title && s.authors && s.year && s.link))) {
      fail(`${file} needs a title, and authors, a year and a link (its own, or those of each of its sources)`);
    }
    if (new Set(p.sections).size !== p.sections.length) fail(`${file}: a section is in the list twice`);
    if (!p.topics.length) fail(`${file} has no topic`);
    const covered = new Set();
    for (const t of p.topics) {
      const key = `${file}/${t.slug}`;
      shape(`the topic ${key}`, t, ["slug", "title", "sections", "also", "part", "core"], fail);
      if (!t.title) fail(`the topic ${key} has no title`);
      if (topics.has(key)) fail(`two topics are named ${key}`);
      topics.add(key);
      if (!Object.hasOwn(pages, key)) fail(`the topic ${key} has no page src/pages/paxos/papers/${key}.md`);
      if (!t.sections.length && !t.also?.length) fail(`the topic ${key} names no section, of its paper or in \`also\``);
      for (const s of t.sections) {
        if (!p.sections.includes(s)) fail(`the topic ${key} names the section ${s}, which is not in the list of ${file}`);
        covered.add(s);
      }
      // The sections of other papers: shown, and in no list to cover.
      for (const a of t.also ?? []) {
        shape(`\`also\` of the topic ${key}`, a, ["source", "sections"], fail);
        if (!a.source || !a.sections?.length || a.sections.some((s) => !s)) fail(`the topic ${key} has an \`also\` with no source or no section`);
      }
    }
    const chapters = byPart(p.topics).map((c) => c.part).filter(Boolean), twice = chapters.find((c, k) => chapters.indexOf(c) < k);
    if (twice) fail(`${file}: the topics of the chapter "${twice}" are not consecutive`);
    const open = p.sections.filter((s) => !covered.has(s));
    if (open.length) fail(`no topic of ${file} covers the section ${open.join(", ")}`);
  }
  const user = new Map();
  for (const [key, source] of Object.entries(pages)) {
    if (!topics.has(key)) fail(`the page ${key}.md is a topic of no paper`);
    const page = readPage(source);
    if (`${page.paper}/${page.topic}` !== key) fail(`the front matter of ${key}.md names ${page.paper}/${page.topic}`);
    if (page.scenes.length < 1 || page.scenes.length > 2) fail(`${key}.md has ${page.scenes.length} scenes, not one or two`);
    if ([...page.scenes].sort().join(" ") !== [...page.placed].sort().join(" ")) {
      fail(`${key}.md names the scenes "${page.scenes.join(" ")}" but places "${page.placed.join(" ")}"`);
    }
    if (!inParos(source)) fail(`${key}.md has no box "In paros" (${IN_PAROS}, or a section "## In paros")`);
    for (const s of page.scenes) {
      const id = `${page.paper}/${s}`;
      if (!Object.hasOwn(scenes, id)) fail(`${key}.md names the scene ${s}, but src/papers/${id}.ts does not exist`);
      if (user.has(id)) fail(`the scene ${id} is used twice (${user.get(id)}, ${key})`);
      user.set(id, key);
    }
  }
  for (const [id, scene] of Object.entries(scenes)) {
    if (!user.has(id)) fail(`the scene ${id} is on no page`);
    checkScene(id, scene);
  }
}
