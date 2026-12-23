// The paper walkthroughs (/paxos/papers/): one page per topic of a paper, in
// paper order, with one or two scripted drawings (public/paper.js plays them).
//
// The registry reads the files, so a new paper, topic or scene edits no shared
// list:
//   src/papers/<paper>.ts                      the descriptor of a paper (`Paper`)
//   src/papers/<paper>/<scene>.ts              one scene (`Scene`)
//   src/pages/paxos/papers/<paper>/<topic>.md  one page, with its prose
// Each .ts file has one `export default`. `check()` fails the build when they
// do not agree (src/lib/papers.mjs, with its tests).
import { checkPapers, frames, KINDS, readPage, STATES } from "./lib/papers.mjs";

/** The paper that a walkthrough tells. */
export interface Paper {
  /** The name of the file and of the folders of the paper. */
  slug: string;
  title: string;
  authors: string;
  year: number;
  /** The address of the paper. */
  link: string;
  /** Every section of the paper ("1", "2.1", "A"). Each one is in a topic. */
  sections: string[];
  /** The pages, in the order of the walkthrough. */
  topics: Topic[];
}
export interface Topic {
  slug: string;
  title: string;
  /** The sections of the paper that the page tells. */
  sections: string[];
}

/** A mark. Each one has a glyph too: a colour is never the only mark. */
export type State = "idle" | "chosen" | "voted" | "down" | "retired" | "new" | "quorum";
/** What an actor is: the short tag of its box, and a CSS class. */
export type Kind = "client" | "proposer" | "leader" | "acceptor" | "matchmaker" | "replica"
  | "proxy-leader" | "batcher" | "unbatcher" | "reader" | "reconfigurer";
export interface Actor {
  id: string;
  kind: Kind;
  /** Short: a box is 7 characters wide on a phone when the grid has 6 columns. */
  label: string;
  /** The place, from 0. No other actor has it, also when one of them is hidden. */
  at: [col: number, row: number];
  /** Not drawn until a `show`. Its place stays free. */
  hidden?: boolean;
}
/** A titled box around actors: a configuration, or a row or a column of an
 * acceptor grid. The title of a group of one column is under the box. */
export interface Group { id: string; title: string; members: string[]; hidden?: boolean }
export interface Cell { label: string; state?: "chosen" | "pending" | "empty" | "hole" }
export type Op =
  /** A message to one receiver or to more. A lost one stops half-way with ✕. */
  | { op: "msg"; from: string; to: string | string[]; label: string; lost?: boolean }
  /** The state text under an actor. It replaces the lines before. */
  | { op: "set"; id: string; lines: string[] }
  /** The mark of an actor or of a group. `idle` clears it. */
  | { op: "mark"; id: string; state: State }
  /** Actors or groups. */
  | { op: "show" | "hide"; id: string | string[] }
  /** A row of log slots under an actor. */
  | { op: "slots"; id: string; cells: Cell[] }
  /** A new title for a group. */
  | { op: "title"; id: string; title: string };
/** In a step the messages fly together, and the other ops apply when they
 * arrive. The drawing at a step is the fold of the ops of all steps up to it. */
export interface Step {
  /** The caption: at most 2 sentences and 40 words, `code` in backticks.
   * Without it, the caption of the step before stays. */
  say?: string;
  do?: Op[];
}
export interface Scene {
  title: string;
  /** At most 6 columns and 5 rows. */
  grid: [cols: number, rows: number];
  actors: Actor[];
  groups?: Group[];
  steps: Step[];
}

/** `{ "../a/b/c.ts": x }` by the last `n` parts of the path, with no extension. */
function byName<T>(files: Record<string, T>, n: number): Record<string, T> {
  return Object.fromEntries(Object.entries(files).map(([p, x]) => [p.replace(/\.\w+$/, "").split("/").slice(-n).join("/"), x]));
}
const papers = byName(import.meta.glob<Paper>("./papers/*.ts", { eager: true, import: "default" }), 1);
const scenes = byName(import.meta.glob<Scene>("./papers/*/*.ts", { eager: true, import: "default" }), 2);
// The source only: a page imports its layout, which imports this file.
const pages = byName(import.meta.glob<string>("./pages/paxos/papers/*/*.md", { eager: true, query: "?raw", import: "default" }), 2);

/** Every paper, the oldest first. */
export const PAPERS: Paper[] = Object.values(papers).sort((a, b) => a.year - b.year || a.slug.localeCompare(b.slug));

export const INDEX = "paxos/papers/";
export const pathOf = (paper: Paper, topic: Topic) => `${INDEX}${paper.slug}/${topic.slug}/`;
/** "section 3.1", "sections 3.1, 3.2". */
export const sectionsOf = (topic: Topic) => `section${topic.sections.length > 1 ? "s" : ""} ${topic.sections.join(", ")}`;

/** Fails the build when the descriptors, the pages and the scenes do not agree. */
export function check(): void { checkPapers(papers, pages, scenes); }

/** A topic page: its paper, its place in it, and its scenes for the player. */
export function topicPage(paper: string, topic: string) {
  const p = papers[paper];
  const n = p?.topics.findIndex((t) => t.slug === topic) ?? -1;
  if (n < 0) throw new Error(`papers: no topic ${paper}/${topic}`);
  const ids = readPage(pages[`${paper}/${topic}`]).scenes;
  return {
    paper: p, topic: p.topics[n], n: n + 1, of: p.topics.length,
    data: { kinds: KINDS, states: STATES, scenes: Object.fromEntries(ids.map((id) => [id, frames(scenes[`${paper}/${id}`])])) },
  };
}
