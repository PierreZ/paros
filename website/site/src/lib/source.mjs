// Facts that the site reads from the repository at build time, so that a page
// never holds a copy of code, a list or a count that can go stale. Each reader
// throws when its marker is gone, and a throw fails `npm run build`.
// `src/lib/source.test.mjs` checks each reader against the real files.
import { readFileSync, readdirSync, existsSync } from "node:fs";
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
 * The goals of paros: the table of §1.1 of `docs/architecture/01-goal.md`
 * (`| n | **Goal** | In short |`), the one source of the list.
 * @returns {{ n: number, goal: string, short: string }[]}
 */
export function goals(text = repoFile("docs/architecture/01-goal.md")) {
  const start = text.indexOf("### 1.1 ");
  if (start < 0) throw new Error("01-goal.md has no section 1.1");
  const end = text.indexOf("\n#", start + 1);
  const lines = text.slice(start, end < 0 ? undefined : end).split("\n");
  // The first table of the section: every line of it is the header, the rule or a goal.
  const first = lines.findIndex((l) => l.startsWith("|"));
  if (first < 0) throw new Error("section 1.1 of 01-goal.md has no table of goals");
  const after = lines.findIndex((l, i) => i > first && !l.startsWith("|"));
  const table = lines.slice(first, after < 0 ? lines.length : after);
  const rows = table.slice(2).map((l) => {
    const m = /^\| (\d+) \| \*\*([^*]+)\*\* \| ([^|*[\]]+?) \|$/.exec(l);
    if (!m) throw new Error(`01-goal.md §1.1: a row of the table of goals that the site cannot read: ${l}`);
    return m;
  });
  if (!rows.length) throw new Error("section 1.1 of 01-goal.md has no goal");
  return rows.map((m, i) => {
    if (Number(m[1]) !== i + 1) throw new Error(`goal ${m[1]} is at row ${i + 1}`);
    return { n: Number(m[1]), goal: m[2], short: m[3] };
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
