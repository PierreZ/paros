// After the build: the table of /consensus/proof/ names each flavor of the
// walks of consensus-sim (`for_each_flavor!`) and no other, and each model
// folder and trace spec that it names is in specs/tla/ (src/lib/lists.mjs).
// The other lists of the code (crates, core modules) are checked by their page
// at build time.
import { existsSync, readFileSync, statSync } from "node:fs";
import { codesInColumn, same } from "../src/lib/lists.mjs";
import { ROOT, simFlavors } from "../src/lib/source.mjs";

const page = "dist/consensus/proof/index.html";
const html = readFileSync(page, "utf8");
let bad = 0;
const fail = (msg) => { bad += 1; console.log(`${page}: ${msg}`); };

// A walk of consensus-sim is a plain name; "the decree walk (`src/decree.rs`)" is its own walk.
const walks = codesInColumn(html, "Walks").flat().filter((c) => /^[a-z][a-z0-9_]*$/.test(c));
try { same("flavors of consensus-sim", "consensus/proof/", simFlavors(), walks); } catch (e) { fail(e.message); }
for (const m of codesInColumn(html, "Model").flat()) {
  const dir = ROOT + "specs/tla/" + m;
  if (!m.endsWith("/") || !existsSync(dir) || !statSync(dir).isDirectory()) fail(`the model ${m} is not a folder of specs/tla/`);
}
for (const t of codesInColumn(html, "Trace spec").flat()) {
  if (!existsSync(ROOT + "specs/tla/" + t)) fail(`the trace spec ${t} is not a file of specs/tla/`);
}
console.log(bad ? `consensus/proof/: ${bad} list errors` : "consensus/proof/: each flavor, model and trace spec is in the code.");
process.exit(bad ? 1 : 0);
