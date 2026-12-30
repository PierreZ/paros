// Fails when a reading page of dist/ passes its word budget (src/lib/words.mjs),
// or when any page speaks of the past or the future (src/lib/now.mjs).
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { MAX_SENTENCES, MAX_WORDS, marked, measure, plain, prose } from "../src/lib/words.mjs";
import { ROOT } from "../src/lib/source.mjs";
import { notNow } from "../src/lib/now.mjs";

const files = [];
const walk = (d) => { for (const f of readdirSync(d)) { const p = join(d, f); statSync(p).isDirectory() ? walk(p) : f === "index.html" && files.push(p); } };
walk("dist");
let bad = 0, pages = 0;
for (const f of files.sort()) {
  const html = readFileSync(f, "utf8");
  const main = /<main[\s\S]*?<\/main>/.exec(html);
  if (main) {
    const text = main[0].replace(/<(script|style)[\s\S]*?<\/\1>/g, " ").replace(/<[^>]+>/g, " ").replace(/&[a-z#0-9]+;/g, " ").replace(/\s+/g, " ");
    for (const [name, around] of notNow(text)) { bad += 1; console.log(`${f.slice(5, -10) || "/"}: ${name}, not today: "…${around}…"`); }
  }
  const body = prose(html);
  if (body === null) continue;
  // A marked list is data only when its file holds each of its runs of text.
  for (const { path, runs } of marked(html)) {
    if (!path || !existsSync(ROOT + path) || !statSync(ROOT + path).isFile()) { bad += 1; console.log(`${f}: data-from="${path}" names no file of the repository`); continue; }
    const src = plain(readFileSync(ROOT + path, "utf8"));
    for (const r of runs) if (!src.includes(r)) { bad += 1; console.log(`${f}: "${r.slice(0, 80)}" is not in ${path}, so it is prose, not data`); }
  }
  pages += 1;
  const { words, longest } = measure(body);
  const page = f.slice(5, -10) || "/";
  if (words > MAX_WORDS) { bad += 1; console.log(`${page}: ${words} words of prose (at most ${MAX_WORDS})`); }
  if (longest.n > MAX_SENTENCES) { bad += 1; console.log(`${page}: a paragraph of ${longest.n} sentences (at most ${MAX_SENTENCES}): "${longest.p.slice(0, 90)}…"`); }
}
console.log(`${pages} reading pages: ${bad ? `${bad} over the budget` : "all inside the budget"}.`);
process.exit(bad ? 1 : 0);
