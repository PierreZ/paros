// The word budget of a reading page (website/site/AGENTS.md, "Rules of the
// pages"): at most 300 words of prose, and no paragraph of more than three
// sentences. Tables, code, drawings and widgets do not count. A definition
// list is a table of terms, so it does not count either. A list that the page
// builds from a file of the repository says so with `data-from="<path>"`: it is
// data, not prose, and check-words.mjs fails when the path does not exist.

/** The most prose words on a reading page. */
export const MAX_WORDS = 300;
/** The most sentences in one paragraph. */
export const MAX_SENTENCES = 3;

/** Removes each element that opens with `open` (a regex on its start tag), with its whole subtree. */
function dropElements(html, open) {
  let out = html;
  for (;;) {
    const m = open.exec(out);
    if (!m) return out;
    const tag = m[1];
    const re = new RegExp(`<(/?)${tag}\\b[^>]*>`, "g");
    re.lastIndex = m.index;
    let depth = 0;
    let end = -1;
    for (let t; (t = re.exec(out)); ) {
      if (t[0].endsWith("/>")) continue;
      depth += t[1] ? -1 : 1;
      if (depth === 0) { end = re.lastIndex; break; }
    }
    if (end < 0) throw new Error(`no end for <${tag}> at ${m.index}`);
    out = out.slice(0, m.index) + " " + out.slice(end);
  }
}

const SKIP = [
  /<(table)\b/, /<(dl)\b/, /<([a-z]+)\b[^>]*\bdata-from="/, /<(pre)\b/, /<(script)\b/, /<(style)\b/, /<(svg)\b/,
  /<(div)\b[^>]*class="[^"]*\b(?:arch|strip|seq)\b/,
  /<(div)\b[^>]*data-(?:widget|steps|lab|quorum-picker)\b/,
  /<(div)\b[^>]*class="[^"]*\bcallout status\b/,
];

const text = (html) => html.replace(/<[^>]+>/g, " ")
  .replace(/&nbsp;/g, " ").replace(/&[a-z#0-9]+;/gi, "x").replace(/\s+/g, " ").trim();

/** The prose of one built page: the `<article class="prose">` of the Doc layout, or null. */
export function prose(html) {
  const a = html.indexOf('<article class="prose"');
  if (a < 0) return null;
  const b = html.indexOf("</article>", a);
  if (b < 0) throw new Error("no </article>");
  let body = html.slice(a, b);
  for (const re of SKIP) body = dropElements(body, re);
  return body;
}

/** The repository paths that the `data-from` lists of a built page name. */
export function sources(html) {
  return [...html.matchAll(/\bdata-from="([^"]*)"/g)].map((m) => m[1]);
}

/** Words and the longest paragraph (in sentences) of a prose fragment. */
export function measure(body) {
  const words = text(body).split(" ").filter((w) => /[A-Za-z0-9]/.test(w)).length;
  // A code span is one word: its dots and marks end no sentence.
  const paragraphs = [...body.matchAll(/<p\b[^>]*>([\s\S]*?)<\/p>/g)]
    .map((m) => text(m[1].replace(/<code\b[^>]*>[\s\S]*?<\/code>/g, " code ")));
  const sentences = (p) => p.split(/[.!?](?:\s|$)/).filter((s) => /[A-Za-z0-9]/.test(s)).length;
  const longest = paragraphs.reduce((best, p) => (sentences(p) > best.n ? { n: sentences(p), p } : best), { n: 0, p: "" });
  return { words, longest };
}
