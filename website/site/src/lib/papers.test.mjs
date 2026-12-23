// Unit tests of the paper walkthroughs (npm run test-unit).
import { test } from "node:test";
import assert from "node:assert/strict";
import { apply, checkPapers, checkScene, frames, readPage, start } from "./papers.mjs";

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
  assert.deepEqual(f.start, { hidden: { b: true }, lines: {}, marks: {}, slots: {}, titles: {} });
  assert.deepEqual(f.steps[0].state, f.start);
  assert.deepEqual(f.steps[1].state, { hidden: {}, lines: { a: ["1"] }, marks: { G: "quorum" }, slots: {}, titles: {} });
  assert.deepEqual(f.steps[1].msgs, [{ from: "p", to: "a", label: "x", lost: false }]);
  assert.deepEqual(f.steps[2].state, { hidden: { b: true, G: true }, lines: { a: ["2"] }, marks: { G: "idle" }, slots: { a: [{ label: "x", state: "hole" }] }, titles: { G: "h" } });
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
  ];
  for (const [s, why] of bad) assert.throws(() => checkScene("t/s", s), why);
  // A dot inside a code span ends no sentence, and "<" is text.
  checkScene("t/s", steps({ say: "A `x. y. z.` and i < j are one sentence. This is two." }));
});

const page = (scenes = "s", placed = scenes.split(" ")) => `---\nlayout: x\npaper: p\ntopic: t\nscenes: "${scenes}"\n---\n\nText.\n\n${placed.map((s) => `<div data-scene="${s}">x</div>`).join("\n")}\n`;
const paper = (over = {}) => ({ slug: "p", title: "P", sections: ["1", "2"], topics: [{ slug: "t", title: "T", sections: ["1", "2"] }], ...over });

test("readPage reads the front matter and the places of the scenes", () => {
  assert.deepEqual(readPage(page("a b")), { paper: "p", topic: "t", scenes: ["a", "b"], placed: ["a", "b"] });
});

test("checkPapers: papers, pages, scenes and sections agree", () => {
  const ok = [{ p: paper() }, { "p/t": page() }, { "p/s": scene() }];
  checkPapers(...ok);
  const bad = [
    [[{ q: paper() }, ok[1], ok[2]], /slug "p"/],
    [[ok[0], {}, ok[2]], /p\/t has no page/],
    [[ok[0], { ...ok[1], "p/u": page() }, ok[2]], /p\/u\.md is a topic of no paper/],
    [[{ p: paper({ sections: ["1", "2", "A"] }) }, ok[1], ok[2]], /covers the section A/],
    [[{ p: paper({ sections: ["1"] }) }, ok[1], ok[2]], /names the section 2/],
    [[{ p: paper({ topics: [paper().topics[0], paper().topics[0]] }) }, ok[1], ok[2]], /two topics/],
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
