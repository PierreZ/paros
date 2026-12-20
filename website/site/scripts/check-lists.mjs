// After the build: the table of /consensus/proof/ names each flavor of the
// walks of consensus-sim (`for_each_flavor!`) and no other, and each trace view
// that it names is a `Spec::name` of consensus-sim, or `decree` or `batcher`
// (src/lib/lists.mjs). The other lists of the code (crates, core modules) are
// checked by their page at build time.
import { readFileSync } from "node:fs";
import { codesInColumn, same } from "../src/lib/lists.mjs";
import { ROOT, simFlavors } from "../src/lib/source.mjs";

const page = "dist/consensus/proof/index.html";
const html = readFileSync(page, "utf8");
let bad = 0;
const fail = (msg) => { bad += 1; console.log(`${page}: ${msg}`); };

// A walk of consensus-sim is a name; "the decree walk (`src/decree.rs`)" is its own walk, a path.
const walks = codesInColumn(html, "Walks").flat().filter((c) => !c.includes("/"));
try { same("flavors of consensus-sim", "consensus/proof/", simFlavors(), walks); } catch (e) { fail(e.message); }
// The names of Spec::name only: the arms between its `fn name` and the end of its match.
const specs = readFileSync(ROOT + "crates/sim/consensus-sim/src/cluster/trace.rs", "utf8");
const nameFn = specs.match(/pub fn name\(self\) -> &'static str \{[\s\S]*?\n {4}\}\n/);
if (!nameFn) fail("no Spec::name in crates/sim/consensus-sim/src/cluster/trace.rs");
const views = new Set(["decree", "batcher", ...[...(nameFn ? nameFn[0] : "").matchAll(/Self::\w+ => "(\w+)",/g)].map((m) => m[1])]);
for (const v of codesInColumn(html, "Trace view").flat()) {
  if (!views.has(v)) fail(`the trace view ${v} is not a Spec::name of consensus-sim`);
}
console.log(bad ? `consensus/proof/: ${bad} list errors` : "consensus/proof/: each flavor and trace view is in the code.");
process.exit(bad ? 1 : 0);
