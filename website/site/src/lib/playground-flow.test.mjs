// The flow playground's reading of the engine's view (public/playground/flow-view.js).
import { test } from "node:test";
import assert from "node:assert/strict";
import { COURSE, GROUPS, columns, decode, encode, grouped, logLines, movesOf } from "../../public/playground/flow-view.js";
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
