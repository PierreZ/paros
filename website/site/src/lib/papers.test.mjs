// Unit tests of the paper walkthroughs (npm run test-unit).
import { test } from "node:test";
import assert from "node:assert/strict";
import { apply, byPart, CELL_GLYPHS, chapterOf, checkPapers, checkScene, corePath, COURSE, frames, IN_PAROS, inOrder, KINDS, nextCore, readPage, sourcesOf, start, STATES } from "./papers.mjs";
import { CHART, CHART2, STAGE, STAGE2, TIMELINE, TIMELINE2 } from "../../tests/paper-scenes.mjs";
import { measure, prose } from "./words.mjs";

const scene = (over = {}) => ({
  title: "T", grid: [2, 2],
  actors: [
    { id: "p", kind: "proposer", label: "p", at: [0, 0] },
    { id: "a", kind: "acceptor", label: "a", at: [0, 1] },
    { id: "b", kind: "acceptor", label: "b", at: [1, 1], hidden: true },
  ],
  groups: [{ id: "G", title: "g", members: ["a", "b"] }],
  steps: [{ say: "One." }],
  ...over,
});
const steps = (...s) => scene({ steps: [{ say: "One." }, ...s] });

test("frames: each step holds the fold of the ops up to it, and the start stays", () => {
  const f = frames(steps(
    { say: "Two.", do: [
      { op: "msg", from: "p", to: ["a"], label: "x" },
      { op: "show", id: "b" }, { op: "set", id: "a", lines: ["1"] }, { op: "mark", id: "G", state: "quorum" },
    ] },
    { do: [
      { op: "msg", from: "p", to: ["a", "b"], label: "y", lost: true },
      { op: "set", id: "a", lines: ["2"] }, { op: "slots", id: "a", cells: [{ label: "x", state: "hole" }] },
      { op: "title", id: "G", title: "h" }, { op: "hide", id: ["b", "G"] }, { op: "mark", id: "G", state: "idle" },
    ] },
  ));
  assert.deepEqual(f.start, { hidden: { b: true }, lines: {}, marks: {}, slots: {}, titles: {}, lit: {}, meters: {} });
  assert.deepEqual(f.steps[0].state, f.start);
  assert.deepEqual(f.steps[1].state, { hidden: {}, lines: { a: ["1"] }, marks: { G: "quorum" }, slots: {}, titles: {}, lit: {}, meters: {} });
  assert.deepEqual(f.steps[1].msgs, [{ from: "p", to: "a", label: "x", lost: false }]);
  assert.deepEqual(f.steps[2].state, { hidden: { b: true, G: true }, lines: { a: ["2"] }, marks: { G: "idle" }, slots: { a: [{ label: "x", state: "hole" }] }, titles: { G: "h" }, lit: {}, meters: {} });
  assert.equal(f.steps[2].say, "Two.", "a step with no caption keeps the one before");
  assert.deepEqual(f.steps[2].msgs.map((m) => [m.to, m.lost]), [["a", true], ["b", true]]);
});

test("apply does not change its input", () => {
  const s = start(scene());
  apply(s, [{ op: "show", id: "b" }, { op: "set", id: "a", lines: ["1"] }]);
  assert.deepEqual(s, start(scene()));
});

test("checkScene passes a good scene and names the rule that a bad one breaks", () => {
  checkScene("t/s", scene());
  const actors = scene().actors;
  const bad = [
    [undefined, /export default/],
    [scene({ grid: [7, 2] }), /the grid is \[7,2\]/],
    [scene({ grid: [2, 6] }), /the grid is/],
    [scene({ actors: [...actors, { id: "G", kind: "client", label: "c", at: [1, 0] }] }), /"G" is empty or used twice/],
    [scene({ actors: [...actors, { id: "c", kind: "clown", label: "c", at: [1, 0] }] }), /no kind "clown"/],
    [scene({ actors: [...actors, { id: "c", kind: "client", label: "c", at: [2, 0] }] }), /outside the grid/],
    [scene({ actors: [...actors, { id: "c", kind: "client", label: "c", at: [1, 1] }] }), /b and c are both at \[1,1\]/],
    [scene({ groups: [{ id: "G", title: "g", members: ["z"] }] }), /no actor "z"/],
    [scene({ steps: [] }), /no step/],
    [scene({ steps: [{ do: [] }] }), /first step has no caption/],
    [steps({ say: "One. Two. Three." }), /3 sentences/],
    [steps({ say: Array(41).fill("word").join(" ") }), /41 words/],
    [steps({ say: "A `code." }), /backtick/],
    [steps({ do: [{ op: "msg", from: "p", to: "z", label: "x" }] }), /step 2: no actor "z"/],
    [steps({ do: [{ op: "msg", from: "p", to: "G", label: "x" }] }), /no actor "G"/],
    [steps({ do: [{ op: "show", id: "b" }, { op: "msg", from: "p", to: "b", label: "x" }] }), /hidden actor "b"/],
    [steps({ do: [{ op: "msg", from: "p", to: "a", label: "" }] }), /label/],
    [steps({ do: [{ op: "mark", id: "z", state: "voted" }] }), /no actor or group "z"/],
    [steps({ do: [{ op: "mark", id: "a", state: "red" }] }), /no state "red"/],
    [steps({ do: [{ op: "title", id: "a", title: "x" }] }), /no group "a"/],
    [steps({ do: [{ op: "slots", id: "a", cells: [{ label: "x", state: "full" }] }] }), /no cell state "full"/],
    [steps({ do: [{ op: "move", id: "a" }] }), /no op "move"/],
    [scene({ title: "" }), /no title/],
    [scene({ actors: [], groups: [] }), /no actor/],
    [scene({ groups: [{ id: "G", title: "g", members: [] }] }), /group G has no member/],
    [scene({ groups: [{ id: "p", title: "g", members: ["a"] }] }), /"p" is empty or used twice/],
    [steps({ say: "" }), /an empty caption/],
    [steps({ do: [{ op: "msg", from: "p", to: [], label: "x" }] }), /to nobody/],
    [steps({ do: [{ op: "msg", from: "p", to: "p", label: "x" }] }), /from p to itself/],
    [steps({ do: [{ op: "msg", from: "p", to: ["a", "a"], label: "x" }] }), /to one receiver twice/],
    [steps({ do: [{ op: "set", id: "z", lines: [] }] }), /no actor "z"/],
    [steps({ do: [{ op: "set", id: "a", lines: "x" }] }), /lines of a are not a list/],
    [steps({ do: [{ op: "show", id: "z" }] }), /no actor or group "z"/],
    [steps({ do: [{ op: "hide", id: ["a", "z"] }] }), /no actor or group "z"/],
    [steps({ do: [{ op: "slots", id: "z", cells: [] }] }), /no actor "z"/],
    [steps({ do: [{ op: "slots", id: "a", cells: "x" }] }), /cells of a are not a list/],
    [steps({ do: [{ op: "slots", id: "a", cells: [{ state: "hole" }] }] }), /a cell of a has no label/],
    [steps({ do: [{ op: "meter", id: "z", value: 1, label: "x" }] }), /no actor "z"/],
    [steps({ do: [{ op: "title", id: "G", title: "" }] }), /new title of G is empty/],
  ];
  for (const [s, why] of bad) assert.throws(() => checkScene("t/s", s), why);
  // A dot inside a code span ends no sentence, and "<" is text.
  checkScene("t/s", steps({ say: "A `x. y. z.` and i < j are one sentence. This is two." }));
});

// A field with a wrong name would be ignored in silence: the build has no type check.
test("checkScene refuses a field that the types do not have, and a missing label", () => {
  const actors = scene().actors, msg = { op: "msg", from: "p", to: "a", label: "x" };
  const chart = (over) => ({ ...CHART, ...over }), time = (over) => ({ ...TIMELINE, ...over });
  const bad = [
    [scene({ grids: [2, 2] }), /the scene: no field "grids"/],
    [scene({ unit: "ms" }), /the scene: no field "unit"/],
    [chart({ actors }), /the scene: no field "actors"/],
    [steps({ sya: "Two.", do: [msg] }), /step 2: the step: no field "sya" \(say, do\)/],
    [steps({}), /step 2: no caption and no op/],
    [steps({ do: [] }), /step 2: no caption and no op/],
    [steps({ do: [{ ...msg, lots: true }] }), /the op "msg": no field "lots"/],
    [steps({ do: [{ ...msg, lost: "yes" }] }), /the field "lost" is "yes", not true or false/],
    [steps({ do: [{ op: "slots", id: "a", cells: [{ label: "x", sate: "hole" }] }] }), /a cell of a: no field "sate"/],
    [scene({ actors: [...actors, { id: "c", kind: "client", label: "c", at: [1, 0], hiden: true }] }), /actor c: no field "hiden"/],
    [scene({ actors: [...actors, { id: "c", kind: "client", at: [1, 0] }] }), /actor c has no label/],
    [scene({ groups: [{ id: "G", title: "g", members: ["a"], hide: true }] }), /group G: no field "hide"/],
    [scene({ groups: [{ id: "G", members: ["a"] }] }), /group G has no title/],
    [chart({ bars: [{ ...CHART.bars[0], unit: "ms" }] }), /bar one: no field "unit"/],
    [chart({ lines: [{ ...CHART.lines[0], label: "a" }] }), /line a: no field "label"/],
    [chart({ rules: [{ id: "r", label: "r", value: 1, name: "r" }] }), /rule r: no field "name"/],
    [time({ lanes: [{ id: "c1", label: "c1", name: "c1" }] }), /lane c1: no field "name"/],
    [time({ spans: [{ ...TIMELINE.spans[0], till: 4 }] }), /span w: no field "till"/],
    [time({ ticks: [{ at: 1, label: "x", id: "t" }] }), /a tick: no field "id"/],
  ];
  for (const [s, why] of bad) assert.throws(() => checkScene("t/s", s), why);
});

test("checkScene: an op does not change a hidden thing, and a lit set goes before its actors", () => {
  const lit = { op: "lit", set: "q", ids: ["a"] }, hide = { op: "hide", id: "a" }, off = { op: "lit", set: "q", ids: null };
  const bad = [
    [steps({ do: [lit] }, { do: [hide] }), /step 3: the lit set q has the hidden actor "a"/],
    [steps({ do: [off] }), /no lit set "q" to turn off/],
    [steps({ do: [lit] }, { do: [off] }, { do: [off] }), /step 4: no lit set "q"/],
    [steps({ do: [{ op: "set", id: "b", lines: ["1"] }] }), /the op "set" of the hidden "b"/],
    [steps({ do: [{ op: "meter", id: "b", value: 1, label: "x" }] }), /the op "meter" of the hidden "b"/],
    [{ ...TIMELINE, steps: [{ say: "One.", do: [{ op: "mark", id: "r", state: "voted" }] }] }, /the op "mark" of the hidden "r"/],
    [{ ...TIMELINE2, steps: [{ say: "One.", do: [{ op: "mark", id: "r", state: "voted" }] }] }, /the op "mark" of the hidden "r"/],
  ];
  for (const [s, why] of bad) assert.throws(() => checkScene("t/s", s), why);
  checkScene("t/s", steps({ do: [lit] }, { do: [off, hide] }, { do: [{ op: "mark", id: "a", state: "idle" }] }, { do: [{ op: "set", id: "a", lines: ["1"] }, { op: "show", id: "a" }] }));
});

const page = (scenes = "s", placed = scenes.split(" ")) => `---\nlayout: x\npaper: p\ntopic: t\nscenes: "${scenes}"\n---\n\nText.\n\n${placed.map((s) => `<div data-scene="${s}">x</div>`).join("\n")}\n\n${IN_PAROS}\n\nThe same.\n\n</aside>\n`;
const paper = (over = {}) => ({ slug: "p", title: "P", authors: "A", year: 2001, link: "https://x", sections: ["1", "2"], topics: [{ slug: "t", title: "T", sections: ["1", "2"] }], ...over });

test("readPage reads the front matter and the places of the scenes", () => {
  assert.deepEqual(readPage(page("a b")), { paper: "p", topic: "t", scenes: ["a", "b"], placed: ["a", "b"] });
});

test("checkPapers: papers, pages, scenes and sections agree", () => {
  const ok = [{ p: paper() }, { "p/t": page() }, { "p/s": scene() }];
  checkPapers(...ok);
  checkPapers(ok[0], { "p/t": page().replace(/<aside[^]*<\/aside>/, "## In paros\n\nThe same.") }, ok[2]);
  const bad = [
    [[{ q: paper() }, ok[1], ok[2]], /slug "p"/],
    [[{ p: undefined }, ok[1], ok[2]], /p\.ts has no `export default`/],
    [[{ p: paper({ sections: ["1", "2", "1"] }) }, ok[1], ok[2]], /p: a section is in the list twice/],
    [[{ p: paper({ topics: [] }) }, ok[1], ok[2]], /p has no topic/],
    [[{ p: paper({ topic: [] }) }, ok[1], ok[2]], /p: no field "topic"/],
    [[{ p: paper({ sources: [{ title: "Q", author: "A", year: 2001, link: "https://x" }] }) }, ok[1], ok[2]], /a source of p: no field "author"/],
    [[{ p: paper({ topics: [{ ...paper().topics[0], chapter: "X" }] }) }, ok[1], ok[2]], /the topic p\/t: no field "chapter"/],
    [[{ p: paper({ topics: [{ ...paper().topics[0], core: "yes" }] }) }, ok[1], ok[2]], /the field "core" is "yes"/],
    [[{ p: paper({ topics: [{ ...paper().topics[0], title: "" }] }) }, ok[1], ok[2]], /the topic p\/t has no title/],
    [[{ p: paper({ topics: [{ ...paper().topics[0], also: [{ source: "Q", section: ["1"] }] }] }) }, ok[1], ok[2]], /`also` of the topic p\/t: no field "section"/],
    [[ok[0], { "p/t": page().replace("In paros", "The claim") }, ok[2]], /p\/t\.md has no box "In paros"/],
    [[ok[0], { "p/t": page().replace("In paros", "The claim") + "\nSee ## In paros here.\n" }, ok[2]], /p\/t\.md has no box "In paros"/],
    [[ok[0], {}, ok[2]], /p\/t has no page/],
    [[ok[0], { ...ok[1], "p/u": page() }, ok[2]], /p\/u\.md is a topic of no paper/],
    [[{ p: paper({ order: 0 }) }, ok[1], ok[2]], /the order 0/],
    [[{ p: paper({ order: 1 }), q: paper({ slug: "q", order: 1 }) }, ok[1], ok[2]], /p and q both have the order 1/],
    [[{ p: paper({ link: undefined }) }, ok[1], ok[2]], /needs a title, and authors/],
    [[{ p: paper({ sources: [] }) }, ok[1], ok[2]], /needs a title, and authors/],
    [[{ p: paper({ sections: ["1", "2", "A"] }) }, ok[1], ok[2]], /covers the section A/],
    [[{ p: paper({ sections: ["1"] }) }, ok[1], ok[2]], /names the section 2/],
    [[{ p: paper({ topics: [paper().topics[0], paper().topics[0]] }) }, ok[1], ok[2]], /two topics/],
    [[{ p: paper({ topics: [{ ...paper().topics[0], also: [{ source: "", sections: ["1"] }] }] }) }, ok[1], ok[2]], /`also` with no source/],
    [[{ p: paper({ topics: [{ ...paper().topics[0], also: [{ source: "Q", sections: [] }] }] }) }, ok[1], ok[2]], /`also` with no source/],
    // The sections of another paper cover nothing of this one.
    [[{ p: paper({ topics: [{ ...paper().topics[0], sections: ["1"], also: [{ source: "Q", sections: ["2"] }] }] }) }, ok[1], ok[2]], /covers the section 2/],
    [[ok[0], { "p/t": page().replace("topic: t", "topic: u") }, ok[2]], /front matter/],
    [[ok[0], { "p/t": page("s", []) }, ok[2]], /places ""/],
    [[ok[0], { "p/t": page("s z") }, ok[2]], /p\/z\.ts does not exist/],
    [[ok[0], { "p/t": page("a b c") }, ok[2]], /3 scenes/],
    [[ok[0], ok[1], { ...ok[2], "p/z": scene() }], /p\/z is on no page/],
    [[ok[0], ok[1], { "p/s": scene({ steps: [] }) }], /scene p\/s: no step/],
    [[{ p: paper({ topics: [{ slug: "t", title: "T", sections: ["1"] }, { slug: "u", title: "U", sections: ["2"] }] }) },
      { "p/t": page(), "p/u": page().replace("topic: t", "topic: u") }, ok[2]], /used twice/],
  ];
  for (const [args, why] of bad) assert.throws(() => checkPapers(...args), why);
});

test("the scenes of the tests pass the check, and use each op", () => {
  const all = [STAGE, CHART, TIMELINE, STAGE2, CHART2, TIMELINE2];
  for (const s of all) checkScene("t/s", s);
  const ops = new Set(all.flatMap((s) => s.steps.flatMap((x) => (x.do ?? []).map((o) => o.op))));
  for (const op of ["msg", "slots", "show", "hide", "mark", "lit", "meter", "point", "pin", "unpin", "link", "unlink", "close"]) assert.ok(ops.has(op), op);
});

test("the red marks, the server and the executed slot", () => {
  assert.ok(STATES.wrong && STATES.down && STATES.wrong !== STATES.down, "two red marks, two glyphs");
  assert.equal(new Set(Object.values(STATES)).size, Object.keys(STATES).length, "each state has its glyph");
  assert.ok(CELL_GLYPHS.executed && CELL_GLYPHS.faulty && CELL_GLYPHS.executed !== CELL_GLYPHS.faulty);
  assert.equal(KINDS.server, "SV");
  const f = frames(STAGE);
  assert.equal(f.steps[4].state.marks.s, "wrong");
  assert.equal(f.steps[4].state.marks.C0, "wrong");
  assert.equal(f.steps[0].state.slots.l[2].state, "executed");
  assert.equal(f.steps[0].state.slots.l[3].state, "faulty");
  assert.equal(frames(TIMELINE).steps[3].state.marks.r, "wrong");
  // A topic with sections of another paper passes.
  checkPapers({ p: paper({ topics: [{ ...paper().topics[0], also: [{ source: "Flexible Paxos", sections: ["3", "4.1"] }] }] }) }, { "p/t": page() }, { "p/s": scene() });
});

test("lit and meter: sets at the same time, each with its glyph, and a full bar", () => {
  const f = frames(STAGE);
  assert.equal(f.kind, "stage");
  assert.deepEqual(f.sets, { p1: "◆", p2: "▲" });
  assert.deepEqual(f.steps[3].state.lit, {
    p1: { ids: ["a1", "a2"], title: "Phase 1 quorum of C0" }, p2: { ids: ["a2", "a3"], title: "Phase 2 quorum of C0" } });
  assert.deepEqual(f.steps[3].state.meters.a2, { value: 1, label: "130% asked" });
  assert.deepEqual(Object.keys(f.steps[4].state.lit), ["p2"]);
  const again = frames(steps({ do: [{ op: "lit", set: "q", ids: ["p"], title: "Q" }] }, { do: [{ op: "lit", set: "q", ids: ["a"] }] }));
  assert.equal(again.steps[2].state.lit.q.title, "Q", "a set keeps its title");
});

test("a chart starts empty, and keeps its markers", () => {
  const f = frames(CHART);
  assert.deepEqual(f.start, { hidden: { one: true, two: true, a: true, b: true }, points: {} });
  assert.deepEqual(f.steps[3].state, { hidden: {}, points: { a: { 2: "the knee" } } });
  assert.deepEqual(f.steps[4].state, { hidden: { a: true }, points: { a: { 2: "the knee" }, b: { 1: "" } } });
  assert.deepEqual(f.steps[4].msgs, []);
});

test("a timeline: a pin at the same time is replaced", () => {
  const f = frames({ ...TIMELINE, steps: [{ say: "One.", do: [{ op: "pin", id: "w", at: 1, label: "a" }] }, { do: [{ op: "pin", id: "w", at: 1, label: "b" }, { op: "pin", id: "w", at: 2, label: "c" }] }] });
  assert.deepEqual(f.start, { hidden: { r: true }, marks: {}, pins: {}, links: {}, ends: {} });
  assert.deepEqual(f.steps[0].state.pins, { w: [{ at: 1, label: "a" }] });
  assert.deepEqual(f.steps[1].state.pins, { w: [{ at: 1, label: "b" }, { at: 2, label: "c" }] });
});

test("checkScene names the rule that a new op, a chart or a timeline breaks", () => {
  const one = (base, over, ...ops) => ({ ...base, steps: [{ say: "One.", do: [...(base === CHART ? [{ op: "show", id: ["one", "two", "a", "b"] }] : []), ...ops] }], ...over });
  const bad = [
    [scene({ kind: "film" }), /no kind "film"/],
    [one(CHART, { unit: undefined }), /has a unit/],
    [one(CHART, { bars: Array.from({ length: 11 }, (_, n) => ({ id: `n${n}`, label: "b", value: 1 })) }), /11 bars/],
    [one(CHART, { rules: [1, 2, 3, 4].map((n) => ({ id: `r${n}`, label: "r", value: n })) }), /4 rules/],
    [one(CHART, { bars: [{ id: "one", label: "", value: 1 }] }), /bar label/],
    [one(CHART, { lines: [{ id: "a", name: "", points: [[1, 1], [2, 1]] }] }), /line name/],
    [one(CHART, { lines: [{ id: "a", name: "a", points: [[1, 1]] }] }), /less than two points/],
    [one(CHART, { rules: [{ id: "r", label: "", value: 1 }] }), /rule label/],
    [one(CHART, { rules: [{ id: "a", label: "r", value: 1 }] }), /"a" is empty or used twice/],
    [one(CHART, {}, { op: "point", line: "z", at: 0 }), /no line "z"/],
    [one(CHART, {}, { op: "hide", id: "a" }, { op: "point", line: "a", at: 0 }), /point on the hidden line "a"/],
    [one(CHART, {}, { op: "point", line: "a", at: 0, note: "" }), /the note ""/],
    [one(TIMELINE, { lanes: [{ id: "c1", label: "" }] }), /lane label/],
    [one(TIMELINE, { spans: [] }), /no span/],
    [one(TIMELINE, { spans: [{ id: "a b", lane: "c1", from: 0, to: 1, label: "s" }] }), /of a span has a space/],
    [one(TIMELINE, { spans: [{ id: "s", lane: "c1", from: 0, to: 1, label: "" }] }), /span label/],
    [one(TIMELINE, { ticks: [{ at: "x", label: "t" }] }), /the tick "t" at x/],
    [one(TIMELINE, {}, { op: "pin", id: "w", at: 1, label: "" }), /pin label/],
    [steps({ do: [{ op: "lit", set: "", ids: ["a"] }] }), /no name/],
    [steps({ do: [{ op: "lit", set: "q", ids: [] }] }), /has no actor/],
    [steps({ do: [{ op: "lit", set: "q", ids: ["G"] }] }), /no actor "G"/],
    [steps({ do: [{ op: "lit", set: "q", ids: ["b"] }] }), /hidden actor "b"/],
    [steps({ do: ["1", "2", "3", "4", "5"].map((set) => ({ op: "lit", set, ids: ["a"] })) }), /more than 4 lit sets/],
    [steps({ do: [{ op: "meter", id: "a", value: -1, label: "x" }] }), /value -1/],
    [steps({ do: [{ op: "meter", id: "a", value: 1, label: "" }] }), /meter label/],
    [steps({ do: [{ op: "point", line: "a", at: 0 }] }), /no op "point" in a stage scene/],
    [one(CHART, { max: 0 }), /the max is 0/],
    [one(CHART, { max: 50000 }), /the value 70000/],
    [one(CHART, { bars: [], lines: [] }), /no bar and no line/],
    [one(CHART, { lines: [{ id: "a", name: "a", points: [[1, 1], [1, 2]] }] }), /x does not grow/],
    [one(CHART, { steps: [{ say: "One.", do: [{ op: "show", id: "one" }] }] }), /no step shows "two"/],
    [one(CHART, {}, { op: "point", line: "a", at: 9 }), /no point 9/],
    [one(CHART, {}, { op: "show", id: "z" }), /no bar or line "z"/],
    [one(CHART, {}, { op: "msg", from: "a", to: "b", label: "x" }), /no op "msg" in a chart scene/],
    [one(TIMELINE, { lanes: [] }), /0 lanes/],
    [one(TIMELINE, { spans: [{ id: "s", lane: "z", from: 0, to: 1, label: "s" }] }), /no lane "z"/],
    [one(TIMELINE, { spans: [{ id: "s", lane: "c1", from: 2, to: 1, label: "s" }] }), /from 2 to 1/],
    [one(TIMELINE, {}, { op: "pin", id: "w", at: 41, label: "x" }), /not on the span w/],
    [one(TIMELINE, {}, { op: "pin", id: "r", at: 55, label: "x" }), /hidden span "r"/],
    [one(TIMELINE, {}, { op: "mark", id: "w", state: "red" }), /no state "red"/],
    [one(TIMELINE, {}, { op: "show", id: "z" }), /no span or lane "z"/],
    [one(TIMELINE, {}, { op: "mark", id: "c1", state: "voted" }), /no span "c1"/],
    [one(TIMELINE, {}, { op: "unpin", id: "w", at: 5 }), /no pin at 5/],
    [one(TIMELINE, {}, { op: "link", from: "w", to: "z" }), /no span "z"/],
    [one(TIMELINE, {}, { op: "link", from: "w", to: "w" }), /to itself/],
    [one(TIMELINE, {}, { op: "link", from: "w", to: "r" }), /hidden span "r"/],
    [one(TIMELINE, {}, { op: "link", from: "w", to: "w2", label: "" }), /link label/],
    [one(TIMELINE, {}, { op: "unlink", from: "w", to: "w2" }), /no link from w to w2/],
    [one(TIMELINE, {}, { op: "close", id: "w", to: 5 }), /not open/],
    [one(TIMELINE, { marks: { idle: "x" } }), /no state "idle"/],
    [one(TIMELINE, { marks: { down: "" } }), /name of the mark/],
    [one(TIMELINE2, {}, { op: "close", id: "o", to: 5 }), /cannot end at 5/],
    [one(TIMELINE2, {}, { op: "pin", id: "o", at: 80, label: "x" }, { op: "close", id: "o", to: 70 }), /not on the span o/],
    [{ ...TIMELINE2, steps: [{ say: "One.", do: [{ op: "pin", id: "o", at: 80, label: "x" }] }, { do: [{ op: "close", id: "o", to: 70 }] }] }, /before its pin at 80/],
    [one(TIMELINE2, {}, { op: "link", from: "o", to: "w1" }), /has no end/],
    [one(TIMELINE2, {}, { op: "pin", id: "r", at: 80, label: "x" }), /hidden span "r"/],
    [scene({ marks: { green: "x" } }), /no state "green"/],
    [scene({ paths: ["one"] }), /two short names/],
    [one(CHART, { rules: [{ id: "r", label: "r", value: 1e9 }] }), /the value 1000000000/],
    [one(CHART, { rules: [{ id: "r", label: "r", value: 1 }] }), /no step shows "r"/],
    [one(CHART, { lines: [], rules: [{ id: "r", label: "r", value: 1 }] }), /needs the axes/],
    [one(CHART, { lines: [1, 2, 3, 4, 5, 6].map((n) => ({ id: `l${n}`, name: "l", points: [[1, 1], [2, 1]] })) }), /6 lines/],
  ];
  for (const [s, why] of bad) assert.throws(() => checkScene("t/s", s), why);
});

test("the course: the order of the parts, their numbers, their sources and their groups", () => {
  const p = (slug, over) => paper({ slug, ...over });
  const order = (...ps) => inOrder(ps).map((x) => [x.paper.slug, x.n]);
  assert.deepEqual(order(p("d", { order: 4 }), p("z", { year: 1990 }), p("c", { order: 3 }), p("y", { year: undefined, sources: [{ year: 1980 }] })), [["c", 3], ["d", 4], ["y", 5], ["z", 6]]);
  assert.deepEqual(order(p("b"), p("a")), [["a", 1], ["b", 2]]);
  assert.deepEqual(sourcesOf(paper()), [{ title: "P", authors: "A", year: 2001, link: "https://x" }]);
  assert.deepEqual(byPart([{ slug: "a" }, { slug: "b", part: "X" }, { slug: "c", part: "X" }, { slug: "d", part: "Y" }]).map((g) => [g.part, g.topics.map(([t, n]) => t.slug + n)]),
    [[undefined, ["a1"]], ["X", ["b2", "c3"]], ["Y", ["d4"]]]);
});

test("a meter that goes, a dashed message, links, an open span and a hidden lane", () => {
  const f = frames(STAGE2);
  assert.deepEqual([KINDS.disseminator, KINDS.stabilizer], ["DI", "ST"]);
  assert.equal(new Set(Object.values(KINDS)).size, Object.keys(KINDS).length, "each kind has its tag");
  assert.deepEqual(f.steps[0].msgs, [{ from: "d", to: "x1", label: "x", lost: false }, { from: "d", to: "s", label: "id 7", lost: false, dashed: true }]);
  assert.ok(f.steps[0].state.meters.d);
  assert.deepEqual(f.steps[1].state.meters, {});
  assert.deepEqual(f.marks, { chosen: "fits", down: "does not fit" });
  const t = frames(TIMELINE2);
  assert.deepEqual(t.start.hidden, { c: true, n: true });
  assert.deepEqual(t.spans.filter((s) => s.open).map((s) => s.id), ["o", "n"], "no end, or `open: true`");
  assert.deepEqual(t.steps[0].state.pins, { o: [{ at: 40, label: "index 3" }] });
  assert.deepEqual(t.steps[1].state.pins, { o: [] });
  assert.deepEqual(t.steps[1].state.ends, { o: 60 });
  assert.deepEqual(t.steps[2].state.links["w3 r"], { from: "w3", to: "r", label: "w3 before r" });
  assert.deepEqual(Object.keys(t.steps[3].state.links), ["o n", "w1 w2"]);
  assert.deepEqual(frames(CHART2).steps[2].state.hidden, { l2: true, l3: true, l4: true, l5: true });
});

test("the short path and the chapters", () => {
  const topics = (...all) => all.map(([slug, part, core]) => ({ slug, title: slug, part, core, sections: ["1"] }));
  const a = paper({ slug: "a", order: 1, topics: topics(["a1", "X", true], ["a2", "X"], ["a3", "Y", true]) });
  const b = paper({ slug: "b", order: 3, topics: topics(["b1", undefined], ["b2", undefined, true]) });
  const parts = inOrder([b, a]);
  assert.deepEqual(corePath(parts).map((x) => [x.n, x.topic.slug]), [[1, "a1"], [1, "a3"], [3, "b2"]]);
  assert.equal(nextCore(parts, a.topics[0]).topic.slug, "a3");
  assert.equal(nextCore(parts, a.topics[2]).topic.slug, "b2", "the short path goes on in the next part");
  assert.equal(nextCore(parts, b.topics[1]), undefined);
  assert.equal(nextCore(parts, a.topics[1]), undefined, "a page that is not core has no next one");
  assert.equal(COURSE, 5);
  const c = chapterOf(a.topics, 1);
  assert.deepEqual([c.part, c.n, c.topics.map(([t]) => t.slug)], ["X", 2, ["a1", "a2"]]);
  assert.equal(chapterOf(a.topics, 2).n, 1);
  assert.equal(chapterOf(b.topics, 0), undefined, "a topic with no `part` has no chapter");
});

test("a topic may tell other papers only, but it names a section", () => {
  const with2 = (t) => [{ p: paper({ topics: [paper().topics[0], { slug: "u", title: "U", ...t }] }) },
    { "p/t": page(), "p/u": page("z").replace("topic: t", "topic: u") }, { "p/s": scene(), "p/z": scene() }];
  checkPapers(...with2({ sections: [], also: [{ source: "Q", sections: ["1"] }] }));
  assert.throws(() => checkPapers(...with2({ sections: [] })), /p\/u names no section/);
  assert.throws(() => checkPapers(...with2({ sections: [], also: [] })), /p\/u names no section/);
});

test("the topics of a chapter are consecutive", () => {
  const parts = (...all) => [{ p: paper({ topics: all.map((part, k) => ({ slug: `t${k}`, title: "T", part, sections: ["1", "2"] })) }) },
    Object.fromEntries(all.map((_, k) => [`p/t${k}`, page(`s${k}`).replace("topic: t", `topic: t${k}`)])), Object.fromEntries(all.map((_, k) => [`p/s${k}`, scene()]))];
  checkPapers(...parts("X", "X", "Y"));
  checkPapers(...parts(undefined, "X", undefined));
  assert.throws(() => checkPapers(...parts("X", "Y", "X")), /the topics of the chapter "X" are not consecutive/);
});

test("the place, the short path and the bar of a page are no prose", () => {
  const layout = (extra) => `<main><h1>Why?</h1><p class="lede">One line of the page.</p>${extra ? '<nav class="paper-place"><div class="meta">Part 3 of 4, page 2 of 5</div><ol><li><a href="x"></a></li></ol></nav>' : ""}<article><p>Its text.</p>${extra ? '<nav class="paper-core">Next on the short path: <a>T</a></nav><nav class="paper-foot"><a>Next</a></nav>' : ""}</article></main>`;
  assert.deepEqual(measure(prose(layout(true))), measure(prose(layout(false))));
});
