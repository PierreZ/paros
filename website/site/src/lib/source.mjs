// Facts that the site reads from the repository at build time, so that a page
// never holds a copy of code, a list or a count that can go stale. Each reader
// throws when its marker is gone, and a throw fails `npm run build`.
// `src/lib/source.test.mjs` checks each reader against the real files.
import { appendFileSync, readFileSync, readdirSync, existsSync, statSync } from "node:fs";
import { dirname, join } from "node:path";

/**
 * The root of the repository, with a trailing slash: the first folder above
 * the working directory that holds `Cargo.toml` and `website/site/`. The
 * build bundles this file, so `import.meta.url` does not say where it is.
 */
export const ROOT = (() => {
  for (let dir = process.cwd(); ; dir = dirname(dir)) {
    if (existsSync(join(dir, "Cargo.toml")) && existsSync(join(dir, "website/site"))) return dir + "/";
    if (dirname(dir) === dir) throw new Error(`no repository root above ${process.cwd()}`);
  }
})();

/**
 * Each path that the build reads, once, in `READ_LOG`: `scripts/check-reads.mjs`
 * fails when the filter of `.github/workflows/pages.yml` does not run the site
 * build for a change of one of them. A folder that a reader lists is logged as
 * `<folder>/<new>`: a new file there changes the page too.
 */
export const READ_LOG = ROOT + "website/site/node_modules/.paros-read";
const logged = new Set();
function logRead(path) {
  if (logged.has(path)) return;
  logged.add(path);
  appendFileSync(READ_LOG, path + "\n");
}

/** A file of the repository, as text. */
export function repoFile(path) {
  logRead(path);
  return readFileSync(ROOT + path, "utf8");
}

/** The entries of a folder of the repository. */
function listDir(dir, options) {
  logRead(`${dir}/<new>`);
  return readdirSync(ROOT + dir, options);
}

/**
 * The lines of `text` from the first line with `from` to the next line with
 * `to` (after the `from` line), both included, and `after` more lines, with
 * their common indent taken off. Throws when a marker is missing or when the
 * file ends before the `after` lines, so a page never shows code that is gone.
 */
export function excerpt(text, from, to, after = 0) {
  if (!Number.isInteger(after) || after < 0) throw new Error(`after must be a count of lines, not ${after}`);
  const lines = text.split("\n");
  const a = lines.findIndex((l) => l.includes(from));
  if (a < 0) throw new Error(`no line with ${from}`);
  const b = lines.findIndex((l, i) => i > a && l.includes(to));
  if (b < 0) throw new Error(`no line with ${to} after ${from}`);
  if (b + after >= lines.length) throw new Error(`the file ends before ${after} lines after ${to}`);
  const part = lines.slice(a, b + 1 + after);
  const indent = Math.min(...part.filter((l) => l.trim()).map((l) => l.match(/^ */)[0].length));
  return part.map((l) => l.slice(indent)).join("\n");
}

/** The first line of `text` that contains `needle`, trimmed; throws when none does. */
export function lineWith(text, needle) {
  const line = text.split("\n").find((l) => l.includes(needle));
  if (!line) throw new Error(`no line with ${needle}`);
  return line.trim();
}

/**
 * The runnable examples of the library crates and the programs: each
 * `examples/<name>.rs` of a crate of `crates/lib/` or `crates/bin/`, as `cargo run -p <crate> --example <name>` runs it.
 * `examples/common/` is code that the examples share, not an example. `says`
 * is the first sentence of the doc comment of the file.
 * @returns {{ crate: string, name: string, path: string, says: string }[]}
 */
export function examples() {
  const out = [];
  // A new crate shows here only through its examples folder, which listDir logs.
  const all = ["lib", "bin"].flatMap((g) => readdirSync(ROOT + `crates/${g}`).sort().map((crate) => [g, crate]));
  for (const [group, crate] of all) {
    const dir = `crates/${group}/${crate}/examples`;
    if (!existsSync(ROOT + dir)) { logRead(`${dir}/<new>`); continue; }
    for (const file of listDir(dir).sort()) {
      if (!file.endsWith(".rs")) continue;
      const path = `${dir}/${file}`;
      const doc = repoFile(path).split("\n").filter((l) => l.startsWith("//!")).map((l) => l.slice(3).trim());
      const says = bare(doc.join(" ")).split(/(?<=[.:]) (?=[A-Z])/)[0].replace(/: cargo run -p \S+ --example \S+\.$/, ".").replace(/:$/, ".");
      if (!says) throw new Error(`${path} has no doc comment`);
      out.push({ crate, name: file.slice(0, -3), path, says });
    }
  }
  if (!out.length) throw new Error("no example in crates/{lib,bin}/*/examples");
  return out;
}

/**
 * The goals of paros: the table of the section "The goals" of
 * `docs/design/goals.md` (`| n | **Goal** | In short |`), the one source of the list.
 * @returns {{ n: number, goal: string, short: string }[]}
 */
export function goals(text = repoFile("docs/design/goals.md")) {
  const start = text.indexOf("## The goals\n");
  if (start < 0) throw new Error("goals.md has no section The goals");
  const end = text.indexOf("\n#", start + 1);
  const lines = text.slice(start, end < 0 ? undefined : end).split("\n");
  // The first table of the section: every line of it is the header, the rule or a goal.
  const first = lines.findIndex((l) => l.startsWith("|"));
  if (first < 0) throw new Error("goals.md: the section The goals has no table");
  const after = lines.findIndex((l, i) => i > first && !l.startsWith("|"));
  const table = lines.slice(first, after < 0 ? lines.length : after);
  const rows = table.slice(2).map((l) => {
    const m = /^\| (\d+) \| \*\*([^*]+)\*\* \| ([^|*[\]]+?) \|$/.exec(l);
    if (!m) throw new Error(`goals.md: a row of the table of goals that the site cannot read: ${l}`);
    return m;
  });
  if (!rows.length) throw new Error("goals.md: the section The goals has no goal");
  return rows.map((m, i) => {
    if (Number(m[1]) !== i + 1) throw new Error(`goal ${m[1]} is at row ${i + 1}`);
    return { n: Number(m[1]), goal: m[2], short: m[3] };
  });
}

/**
 * The roles of a journal: the list of the section "The roles in `journal status`"
 * of `docs/demo.md` (`- **Role**: what it does.`).
 * @returns {{ role: string, does: string }[]}
 */
export function journalRoles(text = repoFile("docs/demo.md")) {
  const at = text.indexOf("## The roles in `journal status`\n");
  if (at < 0) throw new Error("demo.md has no section The roles in `journal status`");
  const section = text.slice(at, text.indexOf("\n## ", at + 1));
  const items = section.split("\n- ").slice(1);
  if (!items.length) throw new Error("demo.md: the section of the roles has no role");
  return items.map((item) => {
    const m = /^\*\*([^*]+)\*\*: ([\s\S]+)$/.exec(item.trim());
    if (!m) throw new Error(`demo.md: a role that the site cannot read: ${item}`);
    return { role: m[1], does: m[2].replace(/`/g, "").replace(/\s+/g, " ") };
  });
}

/**
 * The safety oracles of the walks: each `pub const NAME: &str = "…";` of
 * `crates/sim/consensus-sim/src/oracle/*.rs`, with the sentence that a failing
 * run prints. A walk names an oracle by this constant.
 * @returns {{ name: string, says: string, file: string }[]}
 */
export function oracles() {
  const dir = "crates/sim/consensus-sim/src/oracle";
  const out = [];
  for (const file of listDir(dir).sort()) {
    if (!file.endsWith(".rs")) continue;
    const text = repoFile(`${dir}/${file}`);
    const found = [...text.matchAll(/^pub const ([A-Z][A-Z_]+): &str =\s*"([^"\\]+)";/gm)];
    const consts = text.match(/^pub(\([a-z]+\))? const \w+: &(\'static )?str\b/gm) ?? [];
    if (found.length !== consts.length) throw new Error(`cannot read the oracles of ${dir}/${file}: ${consts.length} str constants, ${found.length} read`);
    for (const m of found) out.push({ name: m[1], says: m[2], file: `${dir}/${file}` });
  }
  if (!out.length) throw new Error(`no oracle in ${dir}`);
  return out;
}

/** The words of a number from one to twenty, for a count in a sentence. */
export function spelled(n) {
  const w = ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten",
    "eleven", "twelve", "thirteen", "fourteen", "fifteen", "sixteen", "seventeen", "eighteen", "nineteen", "twenty"];
  if (!Number.isInteger(n) || n < 0 || n >= w.length) throw new Error(`no word for ${n}`);
  return w[n];
}

/**
 * The crates of the workspace, in the order of the table of layers of
 * `scripts/layers.sh` (`scripts/check-layers.sh` fails when a crate of the
 * workspace has no row there), each with its folder and the `description` of
 * its `Cargo.toml`.
 * @returns {{ name: string, layer: number, path: string, description: string }[]}
 */
export function crates(layers = repoFile("scripts/layers.sh")) {
  const m = /LAYER_TABLE='\n([\s\S]*?)\n'/.exec(layers);
  if (!m) throw new Error("scripts/layers.sh has no LAYER_TABLE");
  const groups = readdirSync(ROOT + "crates").filter((g) => statSync(ROOT + `crates/${g}`).isDirectory());
  const out = m[1].split("\n").filter((l) => l.trim()).map((l) => {
    const row = /^(\d+) ([a-z0-9-]+)$/.exec(l.trim());
    if (!row) throw new Error(`a row of LAYER_TABLE that the site cannot read: ${l}`);
    const name = row[2];
    const dirs = groups.map((g) => `crates/${g}/${name}`).filter((d) => existsSync(ROOT + `${d}/Cargo.toml`));
    if (dirs.length !== 1) throw new Error(`crate ${name}: ${dirs.length} folders crates/*/${name} with a Cargo.toml`);
    const desc = /^description = "((?:[^"\\]|\\.)*)"$/m.exec(repoFile(`${dirs[0]}/Cargo.toml`));
    if (!desc) throw new Error(`${dirs[0]}/Cargo.toml has no description`);
    return { name, layer: Number(row[1]), path: dirs[0], description: desc[1].replace(/\\(.)/g, "$1") };
  });
  if (!out.length) throw new Error("LAYER_TABLE of scripts/layers.sh has no crate");
  return out;
}

/**
 * The modules of `paros-consensus` in each of its three layers, as the layer
 * check `scripts/check-core-layers.sh` sorts them: 0 foundations, 1 roles,
 * 2 deployments.
 * @returns {{ foundations: string[], roles: string[], deployments: string[] }}
 */
export function coreLayers(script = repoFile("scripts/check-core-layers.sh")) {
  const body = /^layer\(\) \{\n([\s\S]*?)\n\}/m.exec(script);
  if (!body) throw new Error("check-core-layers.sh has no layer() function");
  const at = [[], [], []];
  for (const m of body[1].matchAll(/^\s*([a-z_ |]+)\) echo (\d) ;;$/gm)) {
    at[Number(m[2])].push(...m[1].split("|").map((s) => s.trim()));
  }
  const [foundations, roles, deployments] = at;
  if (!foundations.length || !roles.length || !deployments.length) throw new Error("check-core-layers.sh: a layer of paros-consensus has no module");
  return { foundations, roles, deployments };
}

/**
 * The flavors of the cluster walks of `consensus-sim`: the list of the macro
 * `for_each_flavor!`, the one list that the tests read.
 * @returns {string[]}
 */
export function simFlavors(text = repoFile("crates/sim/consensus-sim/src/cluster/flavor.rs")) {
  const m = /macro_rules! for_each_flavor \{\s*\(\$m:ident\) => \{\s*\$m! \{([^}]*)\}/.exec(text);
  if (!m) throw new Error("flavor.rs has no for_each_flavor! list");
  const names = m[1].split(",").map((s) => s.trim()).filter(Boolean);
  for (const n of names) if (!/^[a-z][a-z0-9_]*$/.test(n)) throw new Error(`for_each_flavor!: a name the site cannot read: ${n}`);
  if (!names.length) throw new Error("for_each_flavor! lists no flavor");
  return names;
}

/**
 * The planted bugs of `consensus-sim`: `all` holds each variant of its mutant
 * enums, `caught` those that a test of `tests/mutants.rs` plants in a walk
 * and an oracle must catch. The others are controls of the traces: the
 * oracles miss them, and a model checked against the traces must refuse them.
 * @returns {{ all: Set<string>, caught: Set<string> }}
 */
export function plantedBugs(
  sources = ["cluster/flavor.rs", "decree.rs", "batcher.rs"].map((f) => repoFile(`crates/sim/consensus-sim/src/${f}`)),
  tests = repoFile("crates/sim/consensus-sim/tests/mutants.rs"),
) {
  const all = new Set();
  for (const text of sources) {
    const m = /^pub enum (?:|Decree|Batch)Mutant \{\n([\s\S]*?)\n\}/m.exec(text);
    if (!m) throw new Error("consensus-sim: a file with no mutant enum");
    for (const v of m[1].matchAll(/^ {4}([A-Z][A-Za-z]*)\b/gm)) all.add(v[1]);
  }
  const caught = new Set([...tests.matchAll(/\b(?:Decree|Batch)?Mutant::([A-Z][A-Za-z]*)\b/g)].map((m) => m[1]).filter((n) => all.has(n)));
  if (!caught.size) throw new Error("tests/mutants.rs plants no mutant");
  return { all, caught };
}

/**
 * A text with no issue number and no dated decision in parentheses, such as
 * "(#2331 (large writes))" or "(Pierre, 2026-12-10: ...)": that is history,
 * and a page shows the rule.
 */
export const noHistory = (s) => s.replace(/\s*\((?:#\d+|[A-Z][a-z]+, \d{4}-\d\d-\d\d)(?:[^()]|\([^()]*\))*\)/g, "");

/** A Markdown text with no marks: no code ticks, no bold, no link targets. */
const bare = (s) => s.replace(/\]\([^)]*\)/g, "]").replace(/[`*[\]]/g, "").replace(/\s+/g, " ").trim();

/**
 * The cells of a row of a Markdown table, with no marks (`\|` is a bar in a
 * cell), or null for the line under the head. A row that does not end with
 * `|` fails: it would lose a character.
 */
function rowCells(line) {
  if (!/\|\s*$/.test(line)) throw new Error(`a table row that does not end with |: ${line.slice(0, 60)}`);
  const cells = line.trim().slice(1, -1).split(/(?<!\\)\|/).map((c) => bare(c.replace(/\\\|/g, "|")));
  return cells.every((c) => /^:?-+:?$/.test(c)) ? null : cells;
}

/** The text of the section `## heading` of a Markdown text, up to the next `## `. */
export function sectionOf(text, heading) {
  const at = text.indexOf(`\n## ${heading}\n`);
  if (at < 0) throw new Error(`no section "${heading}"`);
  const end = text.indexOf("\n## ", at + 4);
  return text.slice(at, end < 0 ? undefined : end);
}

/**
 * The tables of the section `## heading`, in order: each a list of rows, the
 * head first, each row a list of cells with no Markdown marks.
 */
export function tablesIn(text, heading) {
  const tables = [];
  let rows = [];
  for (const l of [...sectionOf(text, heading).split("\n"), ""]) {
    if (l.startsWith("|")) {
      const cells = rowCells(l);
      if (cells) rows.push(cells);
    } else if (rows.length) { tables.push(rows); rows = []; }
  }
  if (!tables.length) throw new Error(`no table in "${heading}"`);
  return tables;
}

/**
 * The points of a list of the section `## heading`: each item that opens with
 * a bold sentence (`- **One control journal.** The state ...`), with that
 * lead and the sentence after it.
 * @returns {{ lead: string, says: string }[]}
 */
export function pointsOf(text, heading) {
  const out = sectionOf(text, heading).split(/\n(?=- )/).map((item) => /^- \*\*([^*]+?)\*\* ([\s\S]*)/.exec(item.split(/\n\s*\n/)[0]))
    .filter(Boolean).map((m) => ({ lead: bare(m[1]).replace(/\.$/, ""), says: bare(m[2]).split(/(?<=\.) (?=[A-Z])/)[0] }));
  if (!out.length) throw new Error(`no point in "${heading}"`);
  return out;
}

/**
 * The calls of `docs/design/journal-calls.md`: each paragraph that opens with
 * a call in bold (`**\`write(leader, seq, records)\`** appends ...`), with
 * its section, its name, its arguments and its first sentence.
 * @returns {{ section: string, name: string, args: string, says: string }[]}
 */
export function journalCalls(text = repoFile("docs/design/journal-calls.md")) {
  const out = [];
  let section = "";
  for (const para of text.split(/\n\s*\n/)) {
    const h = /^## (.+)$/m.exec(para);
    if (h && para.startsWith("## ")) section = h[1];
    if (/^`[a-z_]+\(/.test(para)) throw new Error(`journal-calls.md: a call that opens a paragraph is not in bold: ${para.slice(0, 50)}`);
    const m = /^\*\*`([a-z_]+)\(([^)]*)\)`\*\* ([\s\S]*)/.exec(para);
    if (m) out.push({ section, name: m[1], args: m[2], says: noHistory(bare(`${m[1]} ${m[3]}`)).split(/(?<=\.) (?=[A-Z`])/)[0].slice(m[1].length + 1) });
  }
  if (!out.length) throw new Error("journal-calls.md: no call");
  return out;
}

/**
 * The numbered list of the section `## heading`: each item that opens with a
 * file (`1. \`examples/journal.rs\`: a program ...`), with the files named
 * before the colon and the first sentence after it.
 * @returns {{ files: string[], says: string }[]}
 */
export function readingOrder(text, heading) {
  const out = sectionOf(text, heading).split(/\n(?=\d+\. )/).map((item) => /^\d+\. ([^:]+): ([\s\S]*)/.exec(item.split(/\n\s*\n/)[0]))
    .filter(Boolean).map((m) => ({ files: [...m[1].matchAll(/`([^`]+)`/g)].map((f) => f[1]), says: bare(m[2]).split(/(?<=\.) (?=[A-Z])/)[0] }));
  if (!out.length || out.some((o) => !o.files.length)) throw new Error(`no list of files in "${heading}"`);
  return out;
}

/**
 * The steps of `docs/demo.md`: each section with its first `sh` block.
 * @returns {{ step: string, id: string, run: string }[]}
 */
export function demoSteps(text = repoFile("docs/demo.md")) {
  const out = [];
  for (const part of text.split(/\n(?=## )/).slice(1)) {
    const step = /^## (.+)/.exec(part)[1];
    const run = /```sh\n([\s\S]*?)\n```/.exec(part);
    if (run) out.push({ step, id: step.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, ""), run: run[1] });
  }
  if (out.length < 3) throw new Error("docs/demo.md: fewer than three steps with a command");
  return out;
}

/**
 * A session of `docs/demo.md` as a terminal shows it: the command that starts the
 * cell (the first `sh` block of the file), then the commands `shows` of the first
 * block of "Write and read a journal", each with what it prints (the comment of
 * its line). `leaves` names the commands whose comment is no output. A command of
 * the block in neither list fails, and so does a name with no command.
 * @returns {{ run: string, prints: string | null }[]}
 */
export function demoSession(shows, leaves, text = repoFile("docs/demo.md")) {
  const block = (part, where) => {
    const m = /```sh\n([\s\S]*?)\n```/.exec(part);
    if (!m) throw new Error(`docs/demo.md: no command in ${where}`);
    return m[1];
  };
  const start = block(text.split(/\n(?=## )/)[0], "the opening");
  const left = new Set([...shows, ...leaves]);
  const out = [];
  for (const line of block(sectionOf(text, "Write and read a journal"), "the session").split("\n")) {
    const name = [...left].find((one) => line.startsWith(`parosctl ${one} `));
    if (!name) throw new Error(`docs/demo.md: the home page neither shows nor leaves out ${line}`);
    left.delete(name);
    if (leaves.includes(name)) continue;
    const m = /^(.*?\S)\s+# (.+)$/.exec(line);
    if (!m) throw new Error(`docs/demo.md: a command with no output: ${line}`);
    out.push({ run: m[1], prints: m[2] });
  }
  if (left.size) throw new Error(`docs/demo.md: the session has no ${[...left].join(", ")}`);
  return [{ run: start, prints: null }, ...out];
}

/**
 * The command that breaks the cell in the step `step` of `docs/demo.md`: the first
 * one that kills a container or wipes a disk, in a block or in the text.
 * @returns {{ step: string, id: string, run: string }}
 */
export function demoBreak(step, text = repoFile("docs/demo.md")) {
  const run = /(?:^|`)((?:docker compose kill|nix run \.#compose -- wipe)\b[^`\n]*)/m.exec(sectionOf(text, step));
  if (!run) throw new Error(`docs/demo.md: the step "${step}" breaks nothing`);
  const { id } = demoSteps(text).find((one) => one.step === step);
  return { step, id, run: run[1] };
}

/**
 * The judges of a simulation, read from the section `heading` of its README:
 * the rows of its tables (judge, rule), or the bold names of a list
 * (`- **name** (where): rule`; only the first sentence of the rule).
 * @returns {{ name: string, rule: string }[]}
 */
export function judgesOf(readme, heading) {
  const part = sectionOf(readme, heading);
  const rows = [...part.matchAll(/^\| ([^|]+?) \| ([^|]+?) \|/gm)]
    .map((m) => ({ name: bare(m[1]), rule: noHistory(bare(m[2])) }))
    .filter((r) => !/^-+$/.test(r.name) && r.name !== "Judge");
  // Every item of the list is a judge: its bold names, then a colon, then the
  // rule. An item of another shape fails, so no judge is dropped.
  const items = part.split(/\n(?=- )/).filter((item) => item.startsWith("- ")).map((item) => {
    const first = item.split(/\n\s*\n/)[0];
    const m = /^- ([\s\S]*?): ([\s\S]*)/.exec(first);
    const names = m ? [...m[1].matchAll(/\*\*([^*]+)\*\*/g)].map((n) => n[1].trim()) : [];
    if (!names.length) throw new Error(`"${heading}": an item with no bold name before a colon: ${first.slice(0, 60)}`);
    const name = names.length === 1 ? names[0] : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`;
    return { name, rule: noHistory(bare(m[2])).split(/(?<=\.) /)[0] };
  });
  const out = rows.length ? rows : items;
  if (!out.length) throw new Error(`no judge in "${heading}"`);
  return out;
}

/**
 * The five simulations: the crate, what it runs (the `description` of its
 * Cargo.toml) and its judges (its README, or the oracles of consensus-sim).
 */
export function simulations() {
  const SIMS = [
    ["consensus-sim", null],
    ["journal-sim", "The judges"],
    ["replicated-state-machine-sim", "The judges"],
    ["election-sim", "The judges"],
    ["parosd-sim", "What turns a seed red"],
  ];
  return SIMS.map(([name, heading]) => {
    const dir = `crates/sim/${name}`;
    const judges = heading ? judgesOf(repoFile(`${dir}/README.md`), heading)
      : oracles().map((o) => ({ name: o.name, rule: o.says }));
    const runs = /^description = "([^"]+)"/m.exec(repoFile(`${dir}/Cargo.toml`));
    if (!runs) throw new Error(`${dir}/Cargo.toml has no description`);
    return { name, path: dir, runs: runs[1], judges };
  });
}

/**
 * The fault levels of journal-sim, from the table of its `level.rs`: each
 * level, the faults that it turns on, and what green means there.
 * @returns {{ level: string, faults: string, green: string }[]}
 */
export function faultLevels(text = repoFile("crates/sim/journal-sim/src/level.rs")) {
  const rows = [...text.matchAll(/^\/\/! \| \[`Level::(\w+)`\] \| ([^|]+) \| ([^|]+) \|$/gm)]
    .map((m) => ({ level: m[1], faults: bare(m[2]), green: bare(m[3]) }));
  const all = /pub const ALL: \[Self; (\d+)\]/.exec(text);
  if (!all || rows.length !== Number(all[1])) throw new Error(`level.rs: ${rows.length} rows in the table, Level::ALL has ${all?.[1]}`);
  return rows;
}

/** The Quint models of paros-consensus: the file and the first line of its doc. */
export function quintModels() {
  const dir = "crates/lib/paros-consensus/models";
  const out = listDir(dir).filter((f) => f.endsWith(".qnt")).sort().map((f) => {
    const doc = repoFile(`${dir}/${f}`).split("\n").filter((l) => l.startsWith("///")).map((l) => l.slice(3).trim());
    const first = doc.join(" ").split(/(?<=\.) /)[0];
    if (!first) throw new Error(`${dir}/${f} has no doc comment`);
    return { name: f.replace(/\.qnt$/, ""), path: `${dir}/${f}`, says: first };
  });
  if (!out.length) throw new Error(`no Quint model in ${dir}`);
  return out;
}

/**
 * The CI workflows, each file of `.github/workflows/`: the name, whether a
 * schedule runs it at night, the first sentence of its head comment (a
 * workflow with none fails), and each job with the first sentence of the
 * comment just above it (empty when it has none).
 */
export function ciWorkflows(files = listDir(".github/workflows").filter((f) => f.endsWith(".yml")).sort()) {
  const sentence = (lines) => noHistory(lines.join(" ").replace(/\s+/g, " ")).trim().split(/(?<=\.) /)[0] ?? "";
  return files.map((file) => {
    const lines = repoFile(`.github/workflows/${file}`).split("\n");
    const name = (lines.find((l) => l.startsWith("name:")) ?? "").replace(/^name:\s*/, "").replace(/^['"]|['"]$/g, "");
    const on = lines.findIndex((l) => l === "on:");
    const at = lines.findIndex((l) => l === "jobs:");
    if (!name || on < 0 || at < 0) throw new Error(`${file}: no name, on or jobs`);
    const head = [];
    for (const l of lines.slice(0, on)) {
      if (/^#/.test(l)) head.push(l.replace(/^#\s?/, ""));
      else if (head.length && !l.trim()) break;
    }
    const jobs = [];
    for (let i = at + 1; i < lines.length; i++) {
      const m = /^  ([a-z][a-z0-9-]*):\s*$/.exec(lines[i]);
      if (!m) continue;
      const doc = [];
      for (let j = i - 1; j > at && /^  #/.test(lines[j]); j--) doc.unshift(lines[j].replace(/^  #\s?/, ""));
      jobs.push({ job: m[1], says: sentence(doc) });
    }
    if (!sentence(head)) throw new Error(`${file}: no comment above \`on:\` that says what the workflow is for`);
    return { file, name, nightly: lines.some((l) => /^\s+- cron:/.test(l)), says: sentence(head), jobs };
  });
}

/** The entries of `docs/design/paper-departures.md`: the number, the title and the paper. */
export function departures(text = repoFile("docs/design/paper-departures.md")) {
  const out = [];
  let paper = "";
  for (const line of text.split("\n")) {
    const h = /^## (.+)$/.exec(line);
    if (h) { paper = h[1]; continue; }
    const m = /^- \*\*([A-Z]+\d+)\. ([^*]+?)\*\*/.exec(line);
    if (m) out.push({ id: m[1], title: bare(m[2]).replace(/\.$/, ""), paper });
  }
  if (!out.length) throw new Error("paper-departures.md: no entry");
  return out;
}

/**
 * The controls of the oracles of consensus-sim (`tests/mutants.rs`): for each
 * oracle constant, the planted bugs that a test expects it to catch, with the
 * flavor of the walk.
 * @returns {Map<string, { mutant: string, flavor: string }[]>}
 */
export function oracleControls(text = repoFile("crates/sim/consensus-sim/tests/mutants.rs")) {
  const out = new Map();
  for (const m of text.matchAll(/caught\(\s*Flavor::([a-z_]+)\(\)[^,]*,\s*Mutant::(\w+)[^,]*,\s*([A-Z_]+),?\s*\)/g)) {
    if (!out.has(m[3])) out.set(m[3], []);
    out.get(m[3]).push({ flavor: m[1], mutant: m[2] });
  }
  if (!out.size) throw new Error("tests/mutants.rs: no control read");
  return out;
}

/**
 * The checks of the walks of consensus-sim that a planted bug must turn red
 * and that are not oracles of `src/oracle/`: mostly the rules that the work
 * goes on. Each one with the text of its constant and its file.
 * @returns {{ name: string, says: string, file: string }[]}
 */
export function walkChecks(controls = oracleControls()) {
  const dir = "crates/sim/consensus-sim/src";
  const oracle = new Set(oracles().map((o) => o.name));
  const found = new Map();
  for (const file of listDir(dir, { recursive: true }).filter((f) => f.endsWith(".rs")).sort()) {
    for (const m of repoFile(`${dir}/${file}`).matchAll(/^pub const ([A-Z][A-Z_]+): &str =\s*"([^"\\]+)";/gm)) {
      found.set(m[1], { name: m[1], says: m[2], file: `${dir}/${file}` });
    }
  }
  const out = [...controls.keys()].filter((n) => !oracle.has(n)).map((n) => {
    if (!found.has(n)) throw new Error(`tests/mutants.rs names ${n}, which is no constant of ${dir}`);
    return found.get(n);
  });
  return out.sort((a, b) => a.name.localeCompare(b.name));
}

/**
 * A Markdown table of a repository file, under the line that starts with
 * `after`: its rows, each a list of cells with no Markdown marks.
 */
export function tableAfter(text, after) {
  const at = text.split("\n").findIndex((l) => l.startsWith(after));
  if (at < 0) throw new Error(`no line that starts with ${after}`);
  const rows = [];
  for (const l of text.split("\n").slice(at + 1)) {
    if (!l.startsWith("|")) { if (rows.length) break; continue; }
    const cells = rowCells(l);
    if (cells) rows.push(cells);
  }
  if (rows.length < 2) throw new Error(`no table after ${after}`);
  return rows;
}
