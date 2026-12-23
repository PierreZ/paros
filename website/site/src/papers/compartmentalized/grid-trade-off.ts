// Section 3.2, "Scale" and "Discussion": the grid grows from 3 to 6 columns,
// with 2 rows (f = 1). The shares are arithmetic: 1 / columns, and 7 of 12 for
// a majority. The columns are frames; a row, a majority and the column of one
// command are lit.
import type { Op, Scene } from "../../papers";

const OLD = ["a1", "a2", "a3", "a4", "a5", "a6"];
const ALL = [...OLD, "a7", "a8", "a9", "a10", "a11", "a12"];
const ROW6 = ["a4", "a5", "a6", "a8", "a10", "a12"];
const share = (ids: string[], votes: number, of: number): Op[] =>
  ids.map((id) => ({ op: "meter", id, value: votes / of, label: `${votes}/${of}` }));
const mark = (ids: string[], state: "idle" | "new"): Op[] => ids.map((id) => ({ op: "mark", id, state }));

const scene: Scene = {
  title: "From 3 columns to 6",
  grid: [6, 5],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "l", kind: "proxy-leader", label: "l1", at: [1, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [3, 4] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 3] },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 3] },
    { id: "a6", kind: "acceptor", label: "a6", at: [2, 3] },
    { id: "a7", kind: "acceptor", label: "a7", at: [3, 2], hidden: true },
    { id: "a8", kind: "acceptor", label: "a8", at: [3, 3], hidden: true },
    { id: "a9", kind: "acceptor", label: "a9", at: [4, 2], hidden: true },
    { id: "a10", kind: "acceptor", label: "a10", at: [4, 3], hidden: true },
    { id: "a11", kind: "acceptor", label: "a11", at: [5, 2], hidden: true },
    { id: "a12", kind: "acceptor", label: "a12", at: [5, 3], hidden: true },
  ],
  groups: [
    { id: "col1", title: "write", members: ["a1", "a4"] },
    { id: "col2", title: "write", members: ["a2", "a5"] },
    { id: "col3", title: "write", members: ["a3", "a6"] },
    { id: "col4", title: "write", members: ["a7", "a8"], hidden: true },
    { id: "col5", title: "write", members: ["a9", "a10"], hidden: true },
    { id: "col6", title: "write", members: ["a11", "a12"], hidden: true },
  ],
  steps: [
    { say: "Three columns, so three write quorums. Six commands, for entries 0 to 5, go to the columns in turn.",
      do: [
        { op: "msg", from: "l", to: ["a1", "a4"], label: "0, 3" },
        { op: "msg", from: "l", to: ["a2", "a5"], label: "1, 4" },
        { op: "msg", from: "l", to: ["a3", "a6"], label: "2, 5" },
      ] },
    { say: "The votes come back. Each acceptor voted for 2 of the 6 commands: its share is 1/3.",
      do: [
        ...OLD.map((from): Op => ({ op: "msg", from, to: "l", label: "Phase2b" })),
        ...share(OLD, 1, 3),
      ] },
    { say: "A row crosses the three columns, so a read quorum has 3 acceptors. A write quorum has 2.",
      do: [{ op: "lit", set: "row", ids: ["a4", "a5", "a6"], title: "row 2: read quorum of 3" }] },
    { say: "Add one column: four write quorums share the commands, 1/4 for each acceptor. The row grows to 4.",
      do: [
        { op: "show", id: ["a7", "a8", "col4"] },
        { op: "lit", set: "row", ids: ["a4", "a5", "a6", "a8"], title: "row 2: read quorum of 4" },
        ...mark(["a7", "a8"], "new"),
        ...share([...OLD, "a7", "a8"], 1, 4),
      ] },
    { say: "Add two more columns. The same six commands: one for each column.",
      do: [
        { op: "lit", set: "row", ids: null },
        { op: "show", id: ["a9", "a10", "a11", "a12", "col5", "col6"] },
        ...mark(["a7", "a8"], "idle"),
        ...mark(["a9", "a10", "a11", "a12"], "new"),
        ...share(ALL, 0, 6),
      ] },
    { say: "Each acceptor votes for 1 of the 6 commands (the requests are not drawn): its share is 1/6.",
      do: [
        ...ALL.map((from): Op => ({ op: "msg", from, to: "l", label: "Phase2b" })),
        ...mark(["a9", "a10", "a11", "a12"], "idle"),
        ...share(ALL, 1, 6),
      ] },
    { say: "One command still needs only 2 votes: one column. The write quorum did not grow.",
      do: [
        { op: "lit", set: "column", ids: ["a11", "a12"], title: "column 6: write quorum of 2" },
      ] },
    { say: "Compare with majorities. With 12 acceptors, each command needs 7 votes, and the share is 7/12.",
      do: [
        { op: "hide", id: ["col1", "col2", "col3", "col4", "col5", "col6"] },
        { op: "lit", set: "column", ids: null },
        { op: "lit", set: "majority", ids: [...OLD, "a7"], title: "a majority: 7 of 12" },
        ...share(ALL, 7, 12),
      ] },
    { say: "Back to the grid, for its cost. The leader fails.",
      do: [
        { op: "lit", set: "majority", ids: null },
        ...share(ALL, 1, 6),
        { op: "mark", id: "p1", state: "down" },
        { op: "show", id: ["col1", "col2", "col3", "col4", "col5", "col6"] },
      ] },
    { say: "The new leader, `p2`, must ask every acceptor of one row.",
      do: [
        { op: "msg", from: "p2", to: ROW6, label: "Phase1a" },
        { op: "lit", set: "row", ids: ROW6, title: "row 2: read quorum of 6" },
      ] },
    { say: "Phase 1 needs 6 answers now. With three columns, 3 answers were sufficient.",
      do: [
        ...ROW6.map((from): Op => ({ op: "msg", from, to: "p2", label: "Phase1b" })),
      ] },
    { say: "But Phase 1 runs once for each new leader. After it, the proxy leader asks one small column for each command.",
      do: [
        { op: "lit", set: "row", ids: null },
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: write quorum of 2" },
        { op: "msg", from: "l", to: ["a1", "a4"], label: "Phase2a⟨6, u⟩" },
      ] },
    { say: "Phase 1 ran once for this leader, with 6 answers. Phase 2 runs for every command, with only 2 votes.",
      do: [
        { op: "msg", from: "a1", to: "l", label: "Phase2b⟨6, u⟩" },
        { op: "msg", from: "a4", to: "l", label: "Phase2b⟨6, u⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
      ] },
  ],
};
export default scene;
