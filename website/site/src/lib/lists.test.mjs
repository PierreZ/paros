// The checks of the lists of the code (src/lib/lists.mjs). `npm run test-unit`.
import { test } from "node:test";
import assert from "node:assert/strict";
import { codesInColumn, same } from "./lists.mjs";

test("same passes when the page has each item of the code and no other", () => {
  same("crates", "the home page", ["a", "b"], ["b", "a"]);
});

test("same fails on an item with no entry, and on a stale entry", () => {
  assert.throws(() => same("crates", "the home page", ["a", "b"], ["a"]), /crates: b has no entry on the home page/);
  assert.throws(() => same("crates", "the home page", ["a"], ["a", "c", "d"]), /the home page names c, d, which are not in the code/);
  assert.throws(() => same("x", "p", ["a"], ["b"]), /a has no entry on p; p names b, which is not in the code/);
});

test("codesInColumn reads the code of one column of the right table", () => {
  const html = `<table><thead><tr><th>A</th></tr></thead><tbody><tr><td><code>no</code></td></tr></tbody></table>
<table><thead><tr><th>Flavor</th><th>Walks</th></tr></thead><tbody>
<tr><td><code>x</code></td><td><code>one</code>, <code>two</code></td></tr>
<tr><td>y</td><td>the walk (<code>src/y.rs</code>)</td></tr></tbody></table>`;
  assert.deepEqual(codesInColumn(html, "Walks"), [["one", "two"], ["src/y.rs"]]);
  assert.throws(() => codesInColumn(html, "Model"), /no table with a column Model/);
  assert.throws(() => codesInColumn("<table><tr><th>W</th></tr><tbody><tr><td>a</td><td>b</td></tr></tbody></table>", "W"), /has 2 cells, not 1/);
});
