// The word budget of a reading page (website/site/AGENTS.md, "Rules of the
// pages"): at most 300 words of prose, and no paragraph of more than three
// sentences. Tables, code, drawings and widgets do not count. A definition
// list is a table of terms, and a <nav> holds links, so neither counts. Text
// that the page builds from a file of the repository says so with
// `data-from="<path>"`: it is data, not prose, and check-words.mjs fails when
// the path is not a file or when a run of its text is not in that file.

/** The most prose words on a reading page. */
export const MAX_WORDS = 300;
/** The most sentences in one paragraph. */
export const MAX_SENTENCES = 3;

/** The index just after the end tag of the `tag` element that opens at `start`. */
function elementEnd(html, start, tag) {
  const re = new RegExp(`<(/?)${tag}\\b[^>]*>`, "g");
  re.lastIndex = start;
  let depth = 0;
  for (let t; (t = re.exec(html)); ) {
    if (t[0].endsWith("/>")) continue;
    depth += t[1] ? -1 : 1;
    if (depth === 0) return re.lastIndex;
  }
  throw new Error(`no end for <${tag}> at ${start}`);
}

/** Removes each element that opens with `open` (a regex on its start tag), with its whole subtree. */
function dropElements(html, open) {
  let out = html;
  for (let m; (m = open.exec(out)); ) out = out.slice(0, m.index) + " " + out.slice(elementEnd(out, m.index, m[1]));
  return out;
}

// The first drops leave no tag inside a string of a script or a comment.
const SKIP = [
  /<(script)\b/, /<(style)\b/, /<(nav)\b/, /<(svg)\b/,
  /<(table)\b/, /<(dl)\b/, /<([a-z]+)\b[^>]*\bdata-from="/, /<(pre)\b/,
  /<(div)\b[^>]*class="[^"]*\b(?:arch|strip|seq)\b/,
  /<(div)\b[^>]*data-(?:widget|steps|lab|quorum-picker)\b/,
  /<(div)\b[^>]*class="[^"]*\bcallout status\b/,
];

const ENTITIES = { amp: "&", lt: "<", gt: ">", quot: '"', "#39": "'", apos: "'", nbsp: " " };
/** The text of a fragment: no tag, the common entities decoded, one space between words. */
export const text = (html) => html.replace(/<[^>]+>/g, " ")
  .replace(/&([a-z#0-9]+);/gi, (_, e) => ENTITIES[e] ?? " ").replace(/\s+/g, " ").trim();

/**
 * The prose of one built page: its `<main>`, without the parts that the rule
 * does not count, or null for a page with no `<main>` (a redirect).
 */
export function prose(html) {
  const a = html.indexOf("<main");
  if (a < 0) return null;
  const b = html.indexOf("</main>", a);
  if (b < 0) throw new Error("no </main>");
  let body = html.slice(a, b).replace(/<!--[\s\S]*?-->/g, " ");
  for (const re of SKIP) body = dropElements(body, re);
  return body;
}

/**
 * Each list that a built page marks `data-from="<path>"`: the path, and the runs
 * of text of the list (a run of three words or more, between two tags).
 */
export function marked(html) {
  const out = [];
  const open = /<([a-z]+)\b[^>]*\bdata-from="([^"]*)"[^>]*>/g;
  for (let m; (m = open.exec(html)); ) {
    const whole = html.slice(m.index, elementEnd(html, m.index, m[1]));
    const runs = whole.replace(/<code\b[^>]*>[\s\S]*?<\/code>/g, "<x>").split(/<[^>]+>/).map(text)
      .filter((r) => r.split(" ").filter((w) => /[A-Za-z]/.test(w)).length >= 3);
    out.push({ path: m[2], runs });
  }
  return out;
}

/** A file of the repository as plain words: no Markdown marks, one space between words. */
export const plain = (src) => src.replace(/\]\([^)]*\)/g, "").replace(/[*_`[\]\\]/g, "").replace(/\s+/g, " ");

/** Words and the longest block (a paragraph, a list item or a quote, in sentences) of a prose fragment. */
export function measure(body) {
  const words = text(body).split(" ").filter((w) => /[A-Za-z0-9]/.test(w)).length;
  // A code span is one word: its dots and marks end no sentence.
  const blocks = [...body.matchAll(/<(p|li|blockquote)\b[^>]*>([\s\S]*?)<\/\1>/g)]
    .map((m) => text(m[2].replace(/<code\b[^>]*>[\s\S]*?<\/code>/g, " code ")));
  const sentences = (p) => p.split(/[.!?]["'”’)\]]*(?:\s|$)/).filter((x) => /[A-Za-z0-9]/.test(x)).length;
  const longest = blocks.reduce((best, p) => (sentences(p) > best.n ? { n: sentences(p), p } : best), { n: 0, p: "" });
  return { words, longest };
}
