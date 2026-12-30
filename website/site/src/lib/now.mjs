// The site shows paros as it is today (AGENTS.md, "What the site is for"):
// no date, no issue number in parentheses, no plan and no old version. This
// finds each such phrase in the text of a page, tables included.

/** The phrases that speak of the past or the future, each with its name. */
export const NOT_NOW = [
  ["a date", /\b20\d\d-\d\d-\d\d\b/],
  ["an issue in parentheses", /\(#\d+/],
  ["a plan", /\b(roadmap|planned|not (yet )?built|not built yet|coming soon|stage \d+ is done)\b/i],
  ["an old version", /\b(parked|at the tag|before the rewrite|v0\.\d+\.\d+-alpha)\b/i],
];

/** Each phrase of `text` that is not about today: [name, the words around it]. */
export function notNow(text) {
  const out = [];
  for (const [name, re] of NOT_NOW) {
    const m = re.exec(text);
    if (m) out.push([name, text.slice(Math.max(0, m.index - 40), m.index + m[0].length + 40).trim()]);
  }
  return out;
}
