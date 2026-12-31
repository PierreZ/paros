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

test("judgesOf reads a table, or the bold names of a list, and fails on neither", async () => {
  const { judgesOf } = await import("./source.mjs");
  const table = "# x\n\n## The judges\n\n| Judge | Rule |\n|---|---|\n| `chain` | one **hash** chain |\n\n## Next\n";
  assert.deepEqual(judgesOf(table, "The judges"), [{ name: "chain", rule: "one hash chain" }]);
  const list = "# x\n\n## Red\n\n- **reign** (wave): one leader.\n  More text. Other.\n- **gone**: no record\n  is lost.\n";
  assert.deepEqual(judgesOf(list, "Red"), [{ name: "reign", rule: "one leader." }, { name: "gone", rule: "no record is lost." }]);
  assert.throws(() => judgesOf(list, "Absent"), /no section/);
  assert.throws(() => judgesOf("# x\n\n## Red\n\ntext\n", "Red"), /no judge/);
});

test("simulations reads the five simulations, each with its judges", async () => {
  const { simulations } = await import("./source.mjs");
  const sims = simulations();
  assert.deepEqual(sims.map((s) => s.name), ["consensus-sim", "journal-sim", "replicated-state-machine-sim", "election-sim", "parosd-sim"]);
  for (const s of sims) assert.ok(s.runs && s.judges.length > 0, s.name);
});

test("faultLevels reads one row for each level of Level::ALL", async () => {
  const { faultLevels } = await import("./source.mjs");
  const levels = faultLevels();
  assert.equal(levels[0].level, "Calm");
  assert.equal(levels.at(-1).level, "Top");
  const text = "//! | [`Level::Calm`] | none | works |\npub const ALL: [Self; 2] = [];";
  assert.throws(() => faultLevels(text), /1 rows in the table, Level::ALL has 2/);
});

test("quintModels and departures read the real files", async () => {
  const { departures, quintModels } = await import("./source.mjs");
  assert.ok(quintModels().some((m) => m.name === "Log" && m.says.endsWith(".")));
  const d = departures();
  assert.equal(d[0].id, "D1");
  assert.equal(new Set(d.map((x) => x.id)).size, d.length);
  assert.throws(() => departures("# none\n"), /no entry/);
});

test("ciWorkflows reads each job, and drops an issue number or a dated decision", async () => {
  const { ciWorkflows } = await import("./source.mjs");
  const rust = ciWorkflows().find((w) => w.file === "rust.yml");
  assert.ok(rust.jobs.some((j) => j.job === "checks" && j.says));
  for (const w of ciWorkflows()) for (const j of w.jobs) assert.doesNotMatch(j.says, /\(#\d+|\d{4}-\d\d-\d\d/, `${w.file} ${j.job}`);
});

test("oracleControls and walkChecks read the controls, and every name is a constant", async () => {
  const { oracleControls, walkChecks } = await import("./source.mjs");
  const c = oracleControls();
  assert.ok(c.get("PERSIST_BEFORE_SEND").some((x) => x.mutant === "SkipPersist"));
  assert.ok(walkChecks(c).every((w) => w.says && w.file.endsWith(".rs")));
  assert.throws(() => walkChecks(new Map([["NOT_A_CONSTANT", []]])), /no constant/);
});

test("tableAfter reads the table under a line, and fails with no table", async () => {
  const { tableAfter } = await import("./source.mjs");
  const text = "Intro\nThese walks:\n\n| A | B |\n|---|---|\n| `x` | y |\n\nafter";
  assert.deepEqual(tableAfter(text, "These walks"), [["A", "B"], ["x", "y"]]);
  assert.throws(() => tableAfter(text, "Gone"), /no line/);
  assert.throws(() => tableAfter("Head\n\ntext", "Head"), /no table/);
});

test("sectionOf and tablesIn read each table of a section, and fail on a cut row", async () => {
  const { sectionOf, tablesIn } = await import("./source.mjs");
  const text = "# T\n\n## A\n\n| X | Y |\n|---|---|\n| `a` | b \\| c |\n\ntext\n\n| P |\n|---|\n| q |\n\n## B\n\nno table\n";
  assert.match(sectionOf(text, "B"), /no table/);
  assert.deepEqual(tablesIn(text, "A"), [[["X", "Y"], ["a", "b | c"]], [["P"], ["q"]]]);
  assert.throws(() => tablesIn(text, "B"), /no table in "B"/);
  assert.throws(() => tablesIn("# T\n\n## A\n\n| X | Y\n", "A"), /does not end with/);
  assert.throws(() => sectionOf(text, "C"), /no section "C"/);
});

test("pointsOf reads the bold lead of each item, and readingOrder the files of each step", async () => {
  const { pointsOf, readingOrder } = await import("./source.mjs");
  const text = "# T\n\n## P\n\n- **One journal.** The state is a fold. More.\n- plain item\n\n## R\n\n1. `a.rs` and `b/`: what they hold. Then more.\n2. `c.rs`: the next.\n";
  assert.deepEqual(pointsOf(text, "P"), [{ lead: "One journal", says: "The state is a fold." }]);
  assert.deepEqual(readingOrder(text, "R"), [{ files: ["a.rs", "b/"], says: "what they hold." }, { files: ["c.rs"], says: "the next." }]);
  assert.throws(() => pointsOf(text, "R"), /no point/);
});

test("journalCalls reads every call in bold, drops history, and fails on a call not in bold", async () => {
  const { journalCalls } = await import("./source.mjs");
  const names = journalCalls().map((c) => c.name);
  for (const n of ["write", "read", "set_leader", "truncate", "members", "reconfigure", "hand_over_matchmakers", "retire"]) assert.ok(names.includes(n), n);
  const text = "## Calls\n\n**`go(a)`** starts a thing (#12 (x)). More.\n";
  assert.deepEqual(journalCalls(text), [{ section: "Calls", name: "go", args: "a", says: "starts a thing." }]);
  assert.throws(() => journalCalls("## Calls\n\n`go(a)` starts.\n"), /not in bold/);
});

test("demoSteps reads the first command of each step, and examples the first sentence of each doc", async () => {
  const { demoSteps, examples } = await import("./source.mjs");
  assert.deepEqual(demoSteps("# D\n\n## One\n\n```sh\na\n```\n\n## Two\n\ntext\n\n## Three step\n\n```sh\nb\nc\n```\n\n## Four\n\n```sh\nd\n```\n").map((s) => [s.id, s.run]),
    [["one", "a"], ["three-step", "b\nc"], ["four", "d"]]);
  assert.throws(() => demoSteps("# D\n\n## One\n\n```sh\na\n```\n"), /fewer than three/);
  const grow = examples().find((e) => e.name === "grow");
  assert.match(grow.says, /^Grow one journal/);
  assert.ok(examples().every((e) => e.says.endsWith(".") && !/cargo run/.test(e.says)));
});

test("demoSession splits a command from what it prints, and drops no line", async () => {
  const { demoSession } = await import("./source.mjs");
  const demo = (...lines) => `# D\n\n\`\`\`sh\nup\n\`\`\`\n\n## Write and read a journal\n\n\`\`\`sh\n${lines.join("\n")}\n\`\`\`\n`;
  const [a, b] = ["parosctl tenant create acme   # Tenant acme created", "parosctl cell status # its health"];
  assert.deepEqual(demoSession(["tenant create"], ["cell status"], demo(a, b)),
    [{ run: "up", prints: null }, { run: "parosctl tenant create acme", prints: "Tenant acme created" }]);
  assert.throws(() => demoSession(["tenant create"], [], demo(a, b)), /neither shows nor leaves out/);
  assert.throws(() => demoSession(["tenant create", "cell status"], [], demo(a)), /has no cell status/);
  assert.throws(() => demoSession(["tenant create"], [], demo("parosctl tenant create acme")), /no output/);
});

test("demoBreak reads the command that breaks the cell, in a block or in the text", async () => {
  const { demoBreak } = await import("./source.mjs");
  assert.deepEqual(demoBreak("Kill one node"), { step: "Kill one node", id: "kill-one-node", run: "docker compose kill parosd2" });
  assert.equal(demoBreak("Kill the controller").run, "docker compose kill parosdN");
  assert.equal(demoBreak("Lose a disk").run, "nix run .#compose -- wipe 4");
  assert.equal(demoBreak("Kill all five").run, "docker compose kill");
  assert.throws(() => demoBreak("Write and read a journal"), /breaks nothing/);
});

test("judgesOf names every judge of a list, also several in one item, and fails on an item with no name", async () => {
  const { judgesOf } = await import("./source.mjs");
  const text = "# x\n\n## Red\n\n- **settle**, the quiet tail: all settles.\n- **Votes**, **stores** and **agreement** (journal-sim): one value (#12 (y)).\n";
  assert.deepEqual(judgesOf(text, "Red"), [{ name: "settle", rule: "all settles." }, { name: "Votes, stores and agreement", rule: "one value." }]);
  assert.throws(() => judgesOf("# x\n\n## Red\n\n- A machine stops.\n", "Red"), /no bold name/);
});
