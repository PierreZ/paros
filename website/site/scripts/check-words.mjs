// Fails when a reading page of dist/ passes its word budget (src/lib/words.mjs).
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { MAX_SENTENCES, MAX_WORDS, measure, prose, sources } from "../src/lib/words.mjs";
import { ROOT } from "../src/lib/source.mjs";

const files = [];
const walk = (d) => { for (const f of readdirSync(d)) { const p = join(d, f); statSync(p).isDirectory() ? walk(p) : f === "index.html" && files.push(p); } };
walk("dist");
let bad = 0, pages = 0;
for (const f of files.sort()) {
  const html = readFileSync(f, "utf8");
  const body = prose(html);
  if (body === null) continue;
  for (const s of sources(html)) if (!s || !existsSync(ROOT + s)) { bad += 1; console.log(`${f}: data-from="${s}" names no file of the repository`); }
  pages += 1;
  const { words, longest } = measure(body);
  const page = f.slice(5, -10) || "/";
  if (words > MAX_WORDS) { bad += 1; console.log(`${page}: ${words} words of prose (at most ${MAX_WORDS})`); }
  if (longest.n > MAX_SENTENCES) { bad += 1; console.log(`${page}: a paragraph of ${longest.n} sentences (at most ${MAX_SENTENCES}): "${longest.p.slice(0, 90)}…"`); }
}
console.log(`${pages} reading pages: ${bad ? `${bad} over the budget` : "all inside the budget"}.`);
process.exit(bad ? 1 : 0);
