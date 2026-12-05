// The lists of the code that each need an entry on a page (idea 7 of the site
// proposal): a crate of the workspace, a module of a role or a deployment of
// `paros-consensus`, a flavor of the walks of `consensus-sim`. `src/lib/source.mjs`
// reads each list from the repository; a page holds its own entries, and
// `same` fails the build when the two differ.

/**
 * Throws when an item of `code` has no entry in `page`, or when an entry of
 * `page` names an item that is not in `code` (it is stale). `what` names the
 * list and `where` the page, for the message.
 * @param {string} what @param {string} where
 * @param {Iterable<string>} code @param {Iterable<string>} page
 */
export function same(what, where, code, page) {
  const c = new Set(code), p = new Set(page);
  const missing = [...c].filter((x) => !p.has(x));
  const stale = [...p].filter((x) => !c.has(x));
  const out = [];
  if (missing.length) out.push(`${missing.join(", ")} ${missing.length > 1 ? "have" : "has"} no entry on ${where}`);
  if (stale.length) out.push(`${where} names ${stale.join(", ")}, which ${stale.length > 1 ? "are" : "is"} not in the code`);
  if (out.length) throw new Error(`${what}: ${out.join("; ")}`);
}

/**
 * The cells of the table whose header row has a column named `column`, in the
 * built HTML of a page: one array of `<code>` texts per body row.
 * @param {string} html @param {string} column
 * @returns {string[][]}
 */
export function codesInColumn(html, column) {
  for (const t of html.matchAll(/<table[^>]*>([\s\S]*?)<\/table>/g)) {
    const heads = [...t[1].matchAll(/<th[^>]*>([\s\S]*?)<\/th>/g)].map((m) => m[1].replace(/<[^>]+>/g, "").trim());
    const at = heads.indexOf(column);
    if (at < 0) continue;
    const body = /<tbody[^>]*>([\s\S]*?)<\/tbody>/.exec(t[1]);
    if (!body) throw new Error(`the table with a column ${column} has no body`);
    return [...body[1].matchAll(/<tr[^>]*>([\s\S]*?)<\/tr>/g)].map((r) => {
      const cells = [...r[1].matchAll(/<td[^>]*>([\s\S]*?)<\/td>/g)].map((m) => m[1]);
      if (cells.length !== heads.length) throw new Error(`a row of the table with a column ${column} has ${cells.length} cells, not ${heads.length}`);
      return [...cells[at].matchAll(/<code>([^<]*)<\/code>/g)].map((m) => m[1]);
    });
  }
  throw new Error(`no table with a column ${column}`);
}
