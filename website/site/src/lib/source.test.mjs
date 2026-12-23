// The readers of source.mjs and code-source.mjs, on the real files of the
// repository and on small texts. `npm run test-unit` (node --test).
import { test } from "node:test";
import assert from "node:assert/strict";
import { examples, excerpt, goals, lineWith, oracles, repoFile, spelled } from "./source.mjs";
import { metaPairs, sourceOf } from "./code-source.mjs";

test("excerpt takes the lines between two markers, and fails when one is gone", () => {
  const text = "a\n    fn x() {\n        y();\n    }\nz";
  assert.equal(excerpt(text, "fn x", "y();", 1), "fn x() {\n    y();\n}");
  assert.throws(() => excerpt(text, "fn gone", "y();"), /no line with fn gone/);
  assert.throws(() => excerpt(text, "fn x", "gone"), /no line with gone after fn x/);
  assert.throws(() => excerpt(text, "fn x", "fn x"), /no line with fn x after fn x/);
  assert.throws(() => excerpt(text, "fn x", "y();", 3), /file ends before 3 lines/);
  assert.throws(() => excerpt(text, "fn x", "y();", NaN), /count of lines/);
});

test("lineWith finds one line, and fails when none has the needle", () => {
  assert.equal(lineWith("a\n  b c\n", "b"), "b c");
  assert.throws(() => lineWith("a", "b"), /no line with b/);
});

test("examples lists each example file of the library crates, never examples/common", () => {
  const all = examples();
  assert.ok(all.some((e) => e.crate === "paros-consensus" && e.name === "grow"));
  assert.ok(all.every((e) => e.name !== "common" && e.path.endsWith(`${e.name}.rs`)));
  for (const e of all) assert.ok(repoFile(e.path).length > 0, e.path);
});

test("goals reads the table of The goals, in order", () => {
  const g = goals();
  assert.ok(g.length >= 1);
  g.forEach((row, i) => assert.equal(row.n, i + 1));
  assert.equal(g[0].goal, "A journal service for tenants");
  assert.throws(() => goals("# no section"), /no section The goals/);
  const head = "## The goals\n\n| # | Goal | In short |\n|---|---|---|\n";
  assert.throws(() => goals(head + "| 2 | **B** | b |\n"), /goal 2 is at row 1/);
  assert.throws(() => goals(head + "| 1 | **A** | a |\n| 2 | **B** | b | \n"), /cannot read/);
  assert.throws(() => goals(head + "| 1 | **A** | a [link](x) |\n"), /cannot read/);
  assert.equal(goals(head + "| 1 | **A** | a `b` |\n\nAfter.\n")[0].short, "a `b`");
});

test("oracles reads each constant of the oracle files, on one line or two", () => {
  const all = oracles();
  const names = all.map((o) => o.name);
  for (const n of ["ONE_VALUE", "PERSIST_BEFORE_SEND", "READ_SEES_WRITES", "NO_FALSE_SILENCE"]) assert.ok(names.includes(n), n);
  assert.equal(new Set(names).size, names.length);
  for (const o of all) assert.ok(repoFile(o.file).includes(`pub const ${o.name}`), o.name);
});

test("spelled writes a count in words", () => {
  assert.equal(spelled(4), "four");
  assert.equal(spelled(11), "eleven");
  assert.throws(() => spelled(21));
});

test("a code block with source= is read from the repository", () => {
  assert.deepEqual(metaPairs('source="a.md" from="loop {" to="x \\"y\\""'), { source: "a.md", from: "loop {", to: 'x "y"' });
  assert.equal(sourceOf("title=x"), null);
  assert.equal(sourceOf('source="f" from="b" to="c"', () => "a\nb\nc\nd"), "b\nc");
  assert.throws(() => sourceOf('source="f"', () => ""), /names no from and to/);
  assert.throws(() => sourceOf('source="f" from="b" to="c" after="x"', () => "b\nc\nd"), /count of lines/);
  const loop = sourceOf('source="crates/lib/paros-consensus/README.md" from="loop {" to="node.advance_recovery();" after="1"');
  assert.match(loop, /^loop \{\n[\s\S]*ready\.advance\(\);[\s\S]*\n\}$/);
});

test("crates reads the table of layers, with each crate's folder and description", async () => {
  const { crates } = await import("./source.mjs");
  const all = crates();
  const c = all.find((x) => x.name === "paros-consensus");
  assert.equal(c.path, "crates/lib/paros-consensus");
  assert.equal(c.layer, 0);
  assert.ok(c.description.length > 0);
  assert.ok(all.some((x) => x.name === "consensus-sim"));
  assert.throws(() => crates("no table"), /no LAYER_TABLE/);
  assert.throws(() => crates("LAYER_TABLE='\n0 paros-consensus extra\n'"), /cannot read/);
  assert.throws(() => crates("LAYER_TABLE='\n0 gone-crate\n'"), /0 folders/);
});

test("coreLayers reads the three layers of the layer check of paros-consensus", async () => {
  const { coreLayers } = await import("./source.mjs");
  const l = coreLayers();
  assert.ok(l.foundations.includes("types"));
  assert.ok(l.roles.includes("acceptor") && l.roles.includes("matchmaker"));
  assert.deepEqual(l.deployments.sort(), ["node", "proxy_leader", "replica_node"]);
  assert.throws(() => coreLayers("none"), /no layer\(\) function/);
  assert.throws(() => coreLayers("layer() {\n  case x in\n    a) echo 0 ;;\n  esac\n}"), /has no module/);
});

test("simFlavors reads the list of for_each_flavor!", async () => {
  const { simFlavors } = await import("./source.mjs");
  const f = simFlavors();
  assert.ok(f.includes("multi_paxos") && f.includes("healing"));
  assert.deepEqual(simFlavors("macro_rules! for_each_flavor {\n ($m:ident) => {\n $m! {\n a,\n b_c,\n }\n };\n}"), ["a", "b_c"]);
  assert.throws(() => simFlavors("nothing"), /no for_each_flavor/);
  assert.throws(() => simFlavors("macro_rules! for_each_flavor { ($m:ident) => { $m! { A } } }"), /cannot read: A/);
});

test("plantedBugs splits the mutants that a walk catches from the others", async () => {
  const { plantedBugs } = await import("./source.mjs");
  const real = plantedBugs();
  assert.ok(real.caught.has("ForgetVotes") && real.all.has("EarlyGc"));
  const one = plantedBugs(["pub enum Mutant {\n    /// A doc.\n    A,\n    B(u64),\n}"], "x(Mutant::A); y(Other::B)");
  assert.deepEqual([...one.all], ["A", "B"]);
  assert.deepEqual([...one.caught], ["A"]);
  assert.throws(() => plantedBugs(["nothing"], "Mutant::A"), /no mutant enum/);
  assert.throws(() => plantedBugs(["pub enum Mutant {\n    A,\n}"], ""), /plants no mutant/);
});
