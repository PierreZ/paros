// The site build reads files of the repository (src/lib/source.mjs logs each
// one). A pull request that changes one of them must build the site, or a
// green pull request can break the deploy of main. This check fails when the
// `pull_request.paths` filter of .github/workflows/pages.yml does not match a
// path that the build read. `--reset` empties the log before a build.
import { existsSync, readFileSync, rmSync } from "node:fs";
import { READ_LOG, ROOT } from "../src/lib/source.mjs";

if (process.argv.includes("--reset")) {
  rmSync(READ_LOG, { force: true });
  process.exit(0);
}
if (!existsSync(READ_LOG)) {
  console.error(`check-reads: no ${READ_LOG}: run the build first`);
  process.exit(1);
}

/** The globs of the pull_request paths of pages.yml, as regular expressions. */
export function filters(yml) {
  const at = yml.indexOf("\n  pull_request:\n    paths:\n");
  if (at < 0) throw new Error("pages.yml: no pull_request.paths");
  const out = [];
  for (const line of yml.slice(at).split("\n").slice(3)) {
    const m = /^      - "([^"]+)"$/.exec(line);
    if (m) out.push(new RegExp("^" + m[1].replace(/[.+?^${}()|[\]\\]/g, "\\$&").replace(/\*\*/g, "\u0000").replace(/\*/g, "[^/]*").replace(/\u0000/g, ".*") + "$"));
    else if (!/^\s*#/.test(line)) break;
  }
  if (!out.length) throw new Error("pages.yml: the paths filter is empty");
  return out;
}

const globs = filters(readFileSync(ROOT + ".github/workflows/pages.yml", "utf8"));
const read = [...new Set(readFileSync(READ_LOG, "utf8").split("\n").filter(Boolean))].sort();
const missed = read.filter((p) => !globs.some((g) => g.test(p)));
if (missed.length) {
  console.error(`check-reads: the site build reads ${missed.length} path(s) that the filter of pages.yml does not run it for:`);
  for (const p of missed) console.error(`  ${p}`);
  process.exit(1);
}
console.log(`check-reads: pages.yml builds the site for a change of each of the ${read.length} paths that it reads.`);
