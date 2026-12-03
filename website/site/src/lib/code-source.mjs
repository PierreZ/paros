// A code block of a Markdown page that shows code of the repository is read
// from the file at build time, never copied into the page:
//
//   ```rust source="crates/lib/paros-consensus/README.md" from="loop {" to="node.advance_recovery();" after="1"
//   ```
//
// The block must be empty. `excerpt` of `source.mjs` takes the lines from the
// first line with `from` to the next line with `to`, and `after` more lines;
// a marker that is gone fails the build.
import { excerpt, repoFile } from "./source.mjs";

/** The `key="value"` pairs of the meta string of a fenced code block. */
export function metaPairs(meta) {
  const out = {};
  for (const m of (meta ?? "").matchAll(/(\w+)="((?:[^"\\]|\\.)*)"/g)) out[m[1]] = m[2].replace(/\\(.)/g, "$1");
  return out;
}

/** The text that a block with these meta pairs shows, or null for an ordinary block. */
export function sourceOf(meta, read = repoFile) {
  const m = metaPairs(meta);
  if (!m.source) return null;
  if (!m.from || !m.to) throw new Error(`a code block from ${m.source} names no from and to`);
  const after = m.after === undefined ? 0 : /^\d+$/.test(m.after) ? Number(m.after) : NaN;
  return excerpt(read(m.source), m.from, m.to, after);
}

/**
 * The Sätteri plugin (Astro's Markdown processor) that fills each such block.
 * The file that holds the block is in the error when its marker is gone.
 */
export const repoSource = {
  name: "repo-source",
  code(node, ctx) {
    let text;
    try {
      text = sourceOf(node.meta);
    } catch (e) {
      throw new Error(`${ctx.fileURL ?? "a page"}: ${e.message}`);
    }
    if (text === null) return;
    if (node.value.trim()) throw new Error(`${ctx.fileURL ?? "a page"}: a code block read from the repository must be empty`);
    ctx.setProperty(node, "value", text);
    ctx.setProperty(node, "meta", null);
  },
};
