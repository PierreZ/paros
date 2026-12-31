// The flow playground's reading of the engine's view (public/playground/flow-view.js).
import { test } from "node:test";
import assert from "node:assert/strict";
import { COURSE, GROUPS, NET, columns, decode, encode, gridRows, grouped, layout, logLines, movesOf } from "../../public/playground/flow-view.js";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";

const VIEW = {
  lanes: [
    { id: "n1", kind: "acceptor", name: "acceptor 1" },
    { id: "client", kind: "client", name: "the client" },
    { id: "p0", kind: "proxy", name: "proxy leader 0" },
    { id: "b0", kind: "batcher", name: "batcher 0" },
  ],
  log: [{ slot: 0, values: [["hello", ["n1", "p0"]]] }, { slot: 1, values: [["a", ["n1"]], ["b", ["p0"]]] }],
};

test("the lanes go in the order of a write", () => {
  assert.deepEqual(grouped(VIEW).map((g) => g.kind), ["client", "batcher", "acceptor", "proxy"]);
  assert.deepEqual([...columns(VIEW)], [["client", 0], ["b0", 1], ["n1", 2], ["p0", 3]]);
});

test("the moves go into the address and come back the same", () => {
  const moves = [
    { do: "write", value: "a.b c/é" }, { do: "next" }, { do: "deliver", id: 12 }, { do: "drop", id: 3 },
    { do: "settle" }, { do: "tick" }, { do: "read", replica: 2 }, { do: "crash", who: "p0" },
    { do: "restart", who: "p0" }, { do: "campaign", who: "n2" }, { do: "replace", dead: "n3" },
    { do: "partition", who: "r1" }, { do: "heal", who: "r1" },
  ];
  assert.deepEqual(decode(encode(moves)), moves);
  assert.deepEqual(decode(""), []);
  assert.deepEqual(decode("dzz.q.d.r.n"), [{ do: "next" }], "a word that means nothing is left out");
  // Through a real address, as the page reads it back.
  const odd = [{ do: "write", value: "a.b" }, { do: "write", value: "100%41" }, { do: "write", value: "x#y&z=1" }];
  assert.deepEqual(movesOf(new URL(`x:#moves=${encode(odd)}`).hash), odd);
  assert.deepEqual(movesOf(""), []);
});

test("a slot with two values is marked, with the names of who learned each", () => {
  const lines = logLines(VIEW);
  assert.equal(lines[0].two, false);
  assert.deepEqual(lines[0].values[0].by, ["acceptor 1", "proxy leader 0"]);
  assert.equal(lines[1].two, true);
});

test("each kind of role links a course page that exists", () => {
  for (const kind of [...GROUPS.map((g) => g.kind), "read"]) {
    const path = COURSE[kind];
    assert.ok(path, kind);
    const page = fileURLToPath(new URL(`../pages/${path.replace(/\/$/, "")}.md`, import.meta.url));
    assert.ok(existsSync(page), `${kind}: ${page}`);
  }
});

test("the grid stands in its rows and columns, and the spare under it", () => {
  const view = {
    lanes: [
      { id: "client", kind: "client", name: "the client" },
      { id: "n1", kind: "acceptor", name: "acceptor 1", grid: [0, 0] },
      { id: "n2", kind: "acceptor", name: "acceptor 2", grid: [0, 1] },
      { id: "n3", kind: "acceptor", name: "acceptor 3", grid: [1, 0] },
      { id: "n4", kind: "acceptor", name: "acceptor 4", grid: [1, 1] },
      { id: "n5", kind: "acceptor", name: "acceptor 5", grid: null, spare: true },
    ],
    grids: [{ ballot: "2.1", members: ["n1", "n2", "n4", "n5"], kind: "reconfiguration", at: ["m0"] }],
  };
  const { at } = layout(view);
  assert.equal(at.get("n1").y, at.get("n2").y, "one row");
  assert.ok(at.get("n1").x < at.get("n2").x, "two columns");
  assert.equal(at.get("n1").x, at.get("n3").x);
  assert.ok(at.get("n5").y > at.get("n3").y, "the spare stands under the grid");
  assert.ok(at.get("client").x < at.get("n1").x);
  for (const p of at.values()) assert.ok(p.x > NET.r && p.x < NET.wide - NET.r);
  // On a phone each group is a row, the grid keeps its rows and columns,
  // and every circle stays inside the picture.
  const phone = layout(view, true);
  assert.ok(phone.at.get("client").y < phone.at.get("n1").y, "the client row comes first");
  assert.equal(phone.at.get("n1").y, phone.at.get("n2").y);
  assert.ok(phone.at.get("n1").x < phone.at.get("n2").x);
  assert.ok(phone.at.get("n5").y > phone.at.get("n3").y);
  for (const p of phone.at.values()) assert.ok(p.x - NET.r >= 0 && p.x + NET.r <= phone.wide && p.y + NET.r <= phone.high);
  assert.deepEqual(gridRows(view)[0].rows, [["acceptor 1", "acceptor 2"], ["acceptor 4", "acceptor 5"]]);
});
