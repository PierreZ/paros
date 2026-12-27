// Facts that the site reads from the repository at build time, so that a page
// never holds a copy of code, a list or a count that can go stale. Each reader
// throws when its marker is gone, and a throw fails `npm run build`.
// `src/lib/source.test.mjs` checks each reader against the real files.
import { readFileSync, readdirSync, existsSync, statSync } from "node:fs";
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

/** A file of the repository, as text. */
export function repoFile(path) {
  return readFileSync(ROOT + path, "utf8");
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
 * The runnable examples of the library crates: each `examples/<name>.rs` of a
 * crate of `crates/lib/`, as `cargo run -p <crate> --example <name>` runs it.
 * `examples/common/` is code that the examples share, not an example.
 * @returns {{ crate: string, name: string, path: string }[]}
 */
export function examples() {
  const out = [];
  for (const crate of readdirSync(ROOT + "crates/lib").sort()) {
    const dir = `crates/lib/${crate}/examples`;
    if (!existsSync(ROOT + dir)) continue;
    for (const file of readdirSync(ROOT + dir).sort()) {
      if (file.endsWith(".rs")) out.push({ crate, name: file.slice(0, -3), path: `${dir}/${file}` });
    }
  }
  if (!out.length) throw new Error("no example in crates/lib/*/examples");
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
 * The roles of a journal: the list of the section "The roles in `status journal`"
 * of `docs/demo.md` (`- **Role**: what it does.`).
 * @returns {{ role: string, does: string }[]}
 */
export function journalRoles(text = repoFile("docs/demo.md")) {
  const at = text.indexOf("## The roles in `status journal`\n");
  if (at < 0) throw new Error("demo.md has no section The roles in `status journal`");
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
  for (const file of readdirSync(ROOT + dir).sort()) {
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
