// The pure part of the paper walkthroughs (src/papers.ts has the types and the
// registry): the fold of the ops of a scene, and the checks that fail the
// build. `frames` runs at build time, so public/paper.js gets the drawing of
// each step ready to show and holds no second fold.
import { measure } from "./words.mjs";

/** The kinds of an actor: the short tag that its box shows. */
export const KINDS = {
  client: "CL", proposer: "PR", leader: "LD", acceptor: "AC", matchmaker: "MM", replica: "RE",
  "proxy-leader": "PL", batcher: "BA", unbatcher: "UB", reader: "RD", reconfigurer: "RC",
};
/** The states of a mark: its glyph, so that a colour is never the only mark. */
export const STATES = { idle: "", chosen: "✓", voted: "●", down: "✕", retired: "–", new: "+", quorum: "■" };
export const CELL_STATES = ["chosen", "pending", "empty", "hole"];

/** The limits of a scene: what stays legible on a phone. */
export const MAX_COLS = 6;
export const MAX_ROWS = 5;
export const MAX_SAY_WORDS = 40;
export const MAX_SAY_SENTENCES = 2;
/** A message label stays on one line. */
export const MAX_LABEL = 40;

const list = (x) => (Array.isArray(x) ? x : [x]);

/** The drawing before the first step: { hidden, lines, marks, slots, titles }, each by id. */
export function start(scene) {
  const hidden = {};
  for (const x of [...scene.actors, ...(scene.groups ?? [])]) if (x.hidden) hidden[x.id] = true;
  return { hidden, lines: {}, marks: {}, slots: {}, titles: {} };
}

/** The drawing after `ops`; `state` does not change. */
export function apply(state, ops = []) {
  const s = { hidden: { ...state.hidden }, lines: { ...state.lines }, marks: { ...state.marks }, slots: { ...state.slots }, titles: { ...state.titles } };
  for (const o of ops) {
    if (o.op === "set") s.lines[o.id] = o.lines;
    else if (o.op === "mark") s.marks[o.id] = o.state;
    else if (o.op === "show") for (const id of list(o.id)) delete s.hidden[id];
    else if (o.op === "hide") for (const id of list(o.id)) s.hidden[id] = true;
    else if (o.op === "slots") s.slots[o.id] = o.cells;
    else if (o.op === "title") s.titles[o.id] = o.title;
  }
  return s;
}

/**
 * The scene as the player reads it: the drawing before the first step, then
 * for each step its caption (the one before when it has none), its messages
 * (one for each receiver) and the drawing at its end.
 */
export function frames(scene) {
  let state = start(scene), say = "";
  const steps = scene.steps.map((step) => {
    say = step.say ?? say;
    state = apply(state, step.do);
    const msgs = (step.do ?? []).filter((o) => o.op === "msg")
      .flatMap((o) => list(o.to).map((to) => ({ from: o.from, to, label: o.label, lost: !!o.lost })));
    return { say, msgs, state };
  });
  return { title: scene.title, grid: scene.grid, actors: scene.actors, groups: scene.groups ?? [], start: start(scene), steps };
}

/** Throws at the first rule that the scene breaks. `name` is `<paper>/<scene>`. */
export function checkScene(name, scene) {
  const fail = (why) => { throw new Error(`scene ${name}: ${why}`); };
  if (!scene || typeof scene !== "object") fail("the file has no `export default scene`");
  if (!scene.title) fail("no title");
  const [cols, rows] = scene.grid ?? [];
  if (!(Number.isInteger(cols) && cols >= 1 && cols <= MAX_COLS && Number.isInteger(rows) && rows >= 1 && rows <= MAX_ROWS)) {
    fail(`the grid is ${JSON.stringify(scene.grid)}, not 1 to ${MAX_COLS} columns and 1 to ${MAX_ROWS} rows`);
  }
  const actors = new Set(), groups = new Set(), places = new Map();
  const unique = (id) => { if (!id || actors.has(id) || groups.has(id)) fail(`the id "${id}" is empty or used twice`); };
  if (!scene.actors?.length) fail("no actor");
  for (const a of scene.actors) {
    unique(a.id);
    actors.add(a.id);
    if (!Object.hasOwn(KINDS, a.kind)) fail(`actor ${a.id}: no kind "${a.kind}" (${Object.keys(KINDS).join(", ")})`);
    const [c, r] = a.at ?? [];
    if (!(Number.isInteger(c) && c >= 0 && c < cols && Number.isInteger(r) && r >= 0 && r < rows)) fail(`actor ${a.id}: the place ${JSON.stringify(a.at)} is outside the grid`);
    const place = `${c},${r}`;
    if (places.has(place)) fail(`actors ${places.get(place)} and ${a.id} are both at [${place}]`);
    places.set(place, a.id);
  }
  for (const g of scene.groups ?? []) {
    unique(g.id);
    groups.add(g.id);
    if (!g.members?.length) fail(`group ${g.id} has no member`);
    for (const m of g.members) if (!actors.has(m)) fail(`group ${g.id}: no actor "${m}"`);
  }
  if (!scene.steps?.length) fail("no step");
  if (!scene.steps[0].say) fail("the first step has no caption");
  let state = start(scene);
  scene.steps.forEach((step, k) => {
    const at = `step ${k + 1}`;
    if (step.say !== undefined) {
      if ((step.say.match(/`/g) ?? []).length % 2) fail(`${at}: a backtick of the caption has no pair`);
      const text = step.say.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
      const { words, longest } = measure(`<p>${text.replace(/`([^`]*)`/g, "<code>$1</code>")}</p>`);
      if (words < 1) fail(`${at}: an empty caption`);
      if (words > MAX_SAY_WORDS) fail(`${at}: a caption of ${words} words (at most ${MAX_SAY_WORDS})`);
      if (longest.n > MAX_SAY_SENTENCES) fail(`${at}: a caption of ${longest.n} sentences (at most ${MAX_SAY_SENTENCES})`);
    }
    const known = (id, ...sets) => { if (!sets.some((s) => s.has(id))) fail(`${at}: no ${sets.map((s) => (s === actors ? "actor" : "group")).join(" or ")} "${id}"`); };
    for (const o of step.do ?? []) {
      if (o.op === "msg") {
        if (!list(o.to).length) fail(`${at}: a message to nobody`);
        for (const id of [o.from, ...list(o.to)]) {
          known(id, actors);
          // The messages fly before the other ops of their step.
          if (state.hidden[id]) fail(`${at}: a message of the hidden actor "${id}" (show it in an earlier step)`);
        }
        if (list(o.to).includes(o.from)) fail(`${at}: a message from ${o.from} to itself`);
        if (!o.label || o.label.length > MAX_LABEL) fail(`${at}: the message label "${o.label}" is empty or longer than ${MAX_LABEL} characters`);
      } else if (o.op === "set") {
        known(o.id, actors);
        if (!Array.isArray(o.lines)) fail(`${at}: the lines of ${o.id} are not a list`);
      } else if (o.op === "mark") {
        known(o.id, actors, groups);
        if (!Object.hasOwn(STATES, o.state)) fail(`${at}: no state "${o.state}" (${Object.keys(STATES).join(", ")})`);
      } else if (o.op === "show" || o.op === "hide") {
        for (const id of list(o.id)) known(id, actors, groups);
      } else if (o.op === "slots") {
        known(o.id, actors);
        for (const c of o.cells) if (c.state !== undefined && !CELL_STATES.includes(c.state)) fail(`${at}: no cell state "${c.state}" (${CELL_STATES.join(", ")})`);
      } else if (o.op === "title") {
        known(o.id, groups);
      } else fail(`${at}: no op "${o.op}"`);
    }
    state = apply(state, step.do);
  });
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

/**
 * Throws when the papers, the pages and the scenes do not agree. `papers` is
 * the descriptors by file name, `pages` the sources of the pages by
 * `<paper>/<topic>`, `scenes` the scenes by `<paper>/<scene>`.
 */
export function checkPapers(papers, pages, scenes) {
  const fail = (why) => { throw new Error(`papers: ${why}`); };
  const topics = new Set();
  for (const [file, p] of Object.entries(papers)) {
    if (!p) fail(`src/papers/${file}.ts has no \`export default\``);
    if (p.slug !== file) fail(`src/papers/${file}.ts has the slug "${p.slug}"`);
    if (new Set(p.sections).size !== p.sections.length) fail(`${file}: a section is in the list twice`);
    if (!p.topics.length) fail(`${file} has no topic`);
    const covered = new Set();
    for (const t of p.topics) {
      const key = `${file}/${t.slug}`;
      if (topics.has(key)) fail(`two topics are named ${key}`);
      topics.add(key);
      if (!Object.hasOwn(pages, key)) fail(`the topic ${key} has no page src/pages/paxos/papers/${key}.md`);
      if (!t.sections.length) fail(`the topic ${key} names no section`);
      for (const s of t.sections) {
        if (!p.sections.includes(s)) fail(`the topic ${key} names the section ${s}, which is not in the list of ${file}`);
        covered.add(s);
      }
    }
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
