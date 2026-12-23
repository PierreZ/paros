// The paper walkthroughs (/paxos/papers/): one course of parts, one page per
// topic of a paper, in paper order, with one or two scripted drawings
// (public/paper.js plays them). The parts: 1 `paxos`, 2 `multi-paxos`,
// 3 `matchmaker`, 4 `compartmentalized`, 5 `ctrl`.
//
// The registry reads the files, so a new part, topic or scene edits no shared
// list:
//   src/papers/<paper>.ts                      the descriptor of a part (`Paper`)
//   src/papers/<paper>/<scene>.ts              one scene (`Scene`)
//   src/pages/paxos/papers/<paper>/<topic>.md  one page, with its prose
// Each .ts file has one `export default`. `check()` fails the build when they
// do not agree (src/lib/papers.mjs, with its tests).
import { byPart, CELL_GLYPHS, chapterOf, checkPapers, corePath, COURSE, frames, inOrder, KINDS, nextCore, readPage, sourcesOf, STATES } from "./lib/papers.mjs";

/** A part of the course: the walkthrough of one paper, or of several. */
export interface Paper {
  /** The name of the file and of the folders of the part. */
  slug: string;
  /** The title of the part. */
  title: string;
  /** The number of the part in the course, from 1. No two parts have the same
   * one. The parts sort by `order`, then by year, then by slug. */
  order?: number;
  /** The paper, when the part reads one paper that has the title of the part.
   * With `sources`, leave the three out. */
  authors?: string;
  year?: number;
  link?: string;
  /** The papers that the part reads. It replaces `authors`, `year` and `link`. */
  sources?: Source[];
  /** Every section of the paper or papers ("1", "2.1", "A"). A label is a free
   * text, unique in the part ("PMS 2.2"). Each one is in a topic. */
  sections: string[];
  /** The pages, in the order of the walkthrough. */
  topics: Topic[];
}
export interface Source { title: string; authors: string; year: number; link: string }
export interface Topic {
  slug: string;
  title: string;
  /** The labels of `Paper.sections` that the page tells. It may be empty when
   * `also` is not. */
  sections: string[];
  /** Sections of other papers that the page uses. The page and the index show
   * them after `sections`; the check of the coverage does not read them. */
  also?: Also[];
  /** The chapter of the topic, for the consecutive topics that have it. The index
   * folds each chapter, and a page shows its place in it. */
  part?: string;
  /** `true`: the page is on the short path of the part, for a reader who wants
   * the main ideas only. The index marks it, and the page links the next core
   * page of the course. In a part with a core topic, each other page says
   * "optional reading". */
  core?: boolean;
}

/** `source`: the short name of a paper ("Flexible Paxos"). `sections`: its own
 * section numbers, with no prefix. */
export interface Also { source: string; sections: string[] }

/** What each kind of scene has. */
interface AnyScene<O> { title: string; steps: Step<O>[] }
/** In a step the messages fly together, and the other ops apply when they
 * arrive. The drawing at a step is the fold of the ops of all steps up to it. */
export interface Step<O = Op> {
  /** The caption: at most 2 sentences and 40 words, `code` in backticks.
   * Without it, the caption of the step before stays. */
  say?: string;
  do?: O[];
}
export type Scene = StageScene | ChartScene | TimelineScene;

// ---- "stage", the default: actors on a grid, and their messages ----

export interface StageScene extends AnyScene<Op> {
  kind?: "stage";
  /** At most 6 columns and 5 rows; 3 or 4 columns read best. */
  grid: [cols: number, rows: number];
  actors: Actor[];
  groups?: Group[];
  /** Other names for marks in the key of this scene (`{ chosen: "fits" }`). */
  marks?: Marks;
  /** The names of the two kinds of path in the key, when the scene has messages
   * with and without `dashed`. The default is "path 1" and "path 2". */
  paths?: [solid: string, dashed: string];
}
/** The name of a mark in the key, at most 40 characters. */
export type Marks = Partial<Record<State, string>>;
/** A mark. Each one has a glyph too: a colour is never the only mark. `hot` is
 * the bottleneck of a system: ink, a thick border and "!" (it is no failure, so
 * it is not red). Two are red: `down` ✕ is a dead process, and `wrong` ✗ is a
 * rule that the run breaks (two values chosen, a wrong answer). */
export type State = "idle" | "chosen" | "voted" | "down" | "retired" | "new" | "quorum" | "hot" | "wrong";
/** What an actor is: the short tag of its box, and a CSS class. A `log` is a
 * neutral box with no tag: a timeline, a name service, a note of an operator. A
 * `server` is one box that is proposer, acceptor and learner. */
export type Kind = "client" | "proposer" | "leader" | "acceptor" | "matchmaker" | "replica"
  | "proxy-leader" | "batcher" | "unbatcher" | "reader" | "reconfigurer" | "learner" | "log" | "server"
  | "disseminator" | "stabilizer";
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
/** `executed`: the replica executed the command of this slot. It has the green of
 * `chosen`, and "»" after its text. `faulty`: the entry on disk is damaged. It
 * has the colour of a fault, a double border, and "≠" after its text. */
export interface Cell { label: string; state?: "chosen" | "pending" | "empty" | "hole" | "executed" | "faulty" }
export type Op =
  /** A message to one receiver or to more: the copies fly together, with one
   * label. A lost one stops half-way with ✕. A message between rows that are
   * not neighbours goes through the lanes between the columns. `dashed`: a
   * second kind of path, with a dashed wire (`StageScene.paths` names both). */
  | { op: "msg"; from: string; to: string | string[]; label: string; lost?: boolean; dashed?: true }
  /** The state text under an actor. It replaces the lines before. */
  | { op: "set"; id: string; lines: string[] }
  /** The mark of an actor or of a group. `idle` clears it. */
  | { op: "mark"; id: string; state: State }
  /** Actors or groups. */
  | { op: "show" | "hide"; id: string | string[] }
  /** A row of log slots under an actor. */
  | { op: "slots"; id: string; cells: Cell[] }
  /** A new title for a group. */
  | { op: "title"; id: string; title: string }
  /** Lights a named set of actors as a quorum, with an outline, a glyph and a
   * line of the legend: `title`, or the title that the lit set has, or its name.
   * `ids: null` turns it off. Up to 4 sets in a scene, also at the same time. An
   * actor in two lit sets has a double outline, "∩" and both glyphs. */
  | { op: "lit"; set: string; ids: string[] | null; title?: string }
  /** The load bar under an actor: `value` from 0 to 1 (more is a full bar), and
   * `label` in print ("90% busy"). It replaces the one before.
   * `value: null` removes the bar. */
  | { op: "meter"; id: string; value: number; label: string }
  | { op: "meter"; id: string; value: null; label?: string };

// ---- "chart": the figures of an evaluation ----

/** Horizontal bars, or lines on one pair of axes. Each bar and line is hidden
 * until a step shows it. A bar prints its value, a line the value of its last
 * point and of each `point`; the table under the chart has every value. */
export interface ChartScene extends AnyScene<ChartOp> {
  kind: "chart";
  /** Of the values: "commands/s", "ms". */
  unit: string;
  /** The end of the value axis, from 0. No value is above it. */
  max: number;
  /** At most 10. `about` prints "≈" before the value: it is read from a figure. */
  bars?: { id: string; label: string; value: number; note?: string; about?: true }[];
  /** At most 5. The x of the points grows, unless the line is `free`: then it is
   * drawn in the order of its points (latency against throughput). */
  lines?: { id: string; name: string; points: [x: number, y: number][]; free?: true }[];
  /** At most 3, in a chart with lines: a dashed horizontal line at a limit, with
   * its label and its value. Hidden until a step shows it. */
  rules?: { id: string; label: string; value: number }[];
  /** The titles of the axes of the lines. */
  x?: string;
  y?: string;
}
export type ChartOp =
  /** Bars, lines or rules. */
  | { op: "show" | "hide"; id: string | string[] }
  /** A marker on point `at` (from 0) of a line, with its value and a note. The
   * markers before stay. */
  | { op: "point"; line: string; at: number; note?: string };

// ---- "timeline": what overlaps, and what comes first ----

export interface TimelineScene extends AnyScene<TimelineOp> {
  kind: "timeline";
  /** At most 6: a client, a server, the experiment. A hidden lane hides its
   * spans too, and its place stays free. */
  lanes: { id: string; label: string; hidden?: boolean }[];
  /** The times have no unit. Spans of one lane that overlap get their own rows;
   * two spans that touch (`a.to === b.from`) share one. An id has no space.
   * An open span (`to: null`, or `open: true`) has no end: it goes to the right
   * edge with a ragged end, until a `close`. */
  spans: { id: string; lane: string; from: number; to?: number | null; open?: boolean; label: string; hidden?: boolean }[];
  /** Vertical lines through all lanes. */
  ticks?: { at: number; label: string }[];
  /** Other names for marks in the key of this scene (`{ down: "does not fit" }`). */
  marks?: Marks;
}
export type TimelineOp =
  /** Spans or lanes. */
  | { op: "show" | "hide"; id: string | string[] }
  /** The mark of a span, with its glyph. `idle` clears it. */
  | { op: "mark"; id: string; state: State }
  /** A point on the span `id`, with a label ("log index 3"). The pins before
   * stay; one at the same time is replaced. */
  | { op: "pin"; id: string; at: number; label: string }
  /** Removes the pin at this time. */
  | { op: "unpin"; id: string; at: number }
  /** An arrow from the end of a span to the start of another: `from` comes before
   * `to`. The label stands under the upper lane of the two.
   * An open span needs its `close` before a link from it. */
  | { op: "link"; from: string; to: string; label?: string }
  | { op: "unlink"; from: string; to: string }
  /** The end of an open span. */
  | { op: "close"; id: string; to: number };

/** `{ "../a/b/c.ts": x }` by the last `n` parts of the path, with no extension. */
function byName<T>(files: Record<string, T>, n: number): Record<string, T> {
  return Object.fromEntries(Object.entries(files).map(([p, x]) => [p.replace(/\.\w+$/, "").split("/").slice(-n).join("/"), x]));
}
const papers = byName(import.meta.glob<Paper>("./papers/*.ts", { eager: true, import: "default" }), 1);
const scenes = byName(import.meta.glob<Scene>("./papers/*/*.ts", { eager: true, import: "default" }), 2);
// The source only: a page imports its layout, which imports this file.
const pages = byName(import.meta.glob<string>("./pages/paxos/papers/*/*.md", { eager: true, query: "?raw", import: "default" }), 2);

/** The parts of the course in order, each with its number. */
export const PARTS: { paper: Paper; n: number }[] = inOrder(Object.values(papers));
export { byPart, sourcesOf };
/** The short path of a part: its core topics, in order. */
export const coreOf = (paper: Paper) => paper.topics.filter((t) => t.core);
export const HAS_CORE = corePath(PARTS).length > 0;

export const INDEX = "paxos/papers/";
export const pathOf = (paper: Paper, topic: Topic) => `${INDEX}${paper.slug}/${topic.slug}/`;
const labels = (sections: string[]) => `section${sections.length > 1 ? "s" : ""}\u00a0${sections.join(", ")}`;
/** "section 3.1", "sections 3.1, 3.2" or ""; the word stays with the first label. */
export const sectionsOf = (topic: Topic) => (topic.sections.length ? labels(topic.sections) : "");
/** "Flexible Paxos section 3" for each paper of `also`, with "; " between, or "". */
export const alsoOf = (topic: Topic) => (topic.also ?? []).map((a) => `${a.source} ${labels(a.sections)}`).join("; ");

/** Fails the build when the descriptors, the pages and the scenes do not agree. */
export function check(): void { checkPapers(papers, pages, scenes); }

/** The pages before and after each page: one line through all parts, with the index at both ends. */
export function pagerOf(paper: Paper) {
  const index = { title: "The papers", path: INDEX };
  const pages = PARTS.flatMap(({ paper: p, n }) => p.topics.map((t) => ({
    title: p === paper ? t.title : `Part ${n}: ${t.title}`, path: pathOf(p, t),
  })));
  return [index, ...pages, index];
}

/** A topic page: its part, its place in the course, and its scenes for the player. */
export function topicPage(paper: string, topic: string) {
  const p = papers[paper];
  const n = p?.topics.findIndex((t) => t.slug === topic) ?? -1;
  if (n < 0) throw new Error(`papers: no topic ${paper}/${topic}`);
  const next = nextCore(PARTS, p.topics[n]);
  const part = PARTS.find((x) => x.paper === p)!.n;
  const ids = readPage(pages[`${paper}/${topic}`]).scenes;
  return {
    paper: p, topic: p.topics[n], n: n + 1, of: p.topics.length,
    part, parts: Math.max(COURSE, PARTS.at(-1)!.n), chapter: chapterOf(p.topics, n),
    optional: !p.topics[n].core && p.topics.some((t) => t.core),
    /** The next page of the short path, on a core page that is not the last one. */
    core: next && { title: next.paper === p ? next.topic.title : `Part ${next.n}: ${next.topic.title}`, path: pathOf(next.paper, next.topic) },
    data: { kinds: KINDS, states: STATES, cells: CELL_GLYPHS, scenes: Object.fromEntries(ids.map((id) => [id, frames(scenes[`${paper}/${id}`])])) },
  };
}
