// Section 3.4, "Scale" and "Discussion". Each drawing gets 6 reads and 6
// writes, shared equally; the counts are arithmetic: a read takes one row, a
// write one column. The bar is the sum, out of 8. The machines keep the
// numbers of a grid of 3 columns: a7 and a8 are a third row, a3 and a6 a third column.
import type { Op, Scene } from "../../papers";

const load = (ids: string[], r: number, w: number): Op[] =>
  ids.map((id) => ({ op: "meter", id, value: (r + w) / 8, label: `R${r} W${w}` }));
const FOUR = ["a1", "a2", "a4", "a5"];

const scene: Scene = {
  title: "R reads and W writes for each machine",
  grid: [6, 5],
  actors: [
    { id: "l1", kind: "proxy-leader", label: "l1", at: [3, 0] },
    { id: "r", kind: "client", label: "c", at: [0, 3] },
    { id: "a1", kind: "acceptor", label: "a1", at: [3, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [4, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 2] },
    { id: "a5", kind: "acceptor", label: "a5", at: [4, 2] },
    { id: "a7", kind: "acceptor", label: "a7", at: [3, 3], hidden: true },
    { id: "a8", kind: "acceptor", label: "a8", at: [4, 3], hidden: true },
    { id: "a3", kind: "acceptor", label: "a3", at: [5, 1], hidden: true },
    { id: "a6", kind: "acceptor", label: "a6", at: [5, 2], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [0, 4], hidden: true },
    { id: "r2", kind: "replica", label: "r2", at: [1, 4], hidden: true },
    { id: "r3", kind: "replica", label: "r3", at: [2, 4], hidden: true },
    { id: "r4", kind: "replica", label: "r4", at: [3, 4], hidden: true },
    { id: "r5", kind: "replica", label: "r5", at: [4, 4], hidden: true },
    { id: "r6", kind: "replica", label: "r6", at: [5, 4], hidden: true },
  ],
  groups: [
    { id: "row1", title: "row 1: read", members: ["a1", "a2"], hidden: true },
    { id: "row2", title: "row 2: read", members: ["a4", "a5"], hidden: true },
    { id: "row3", title: "row 3: read", members: ["a7", "a8"], hidden: true },
    { id: "col1", title: "write", members: ["a1", "a4"], hidden: true },
    { id: "col2", title: "write", members: ["a2", "a5"], hidden: true },
    { id: "col3", title: "write", members: ["a3", "a6"], hidden: true },
  ],
  paths: ["write path", "read path"],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. The clients `c` have six reads, and the proxy leader `l1` has six writes.",
      do: [
        { op: "set", id: "r", lines: ["6 R"] },
        { op: "set", id: "l1", lines: ["6 W"] },
        ...load(FOUR, 0, 0),
      ] },
    { say: "Each read goes to every acceptor of one row. Each acceptor gets half of the reads: 3 of 6.",
      do: [
        { op: "show", id: ["row1", "row2"] },
        { op: "msg", from: "r", to: ["a1", "a2"], label: "3 PreRead⟨⟩", dashed: true },
        { op: "msg", from: "r", to: ["a4", "a5"], label: "3 PreRead⟨⟩", dashed: true },
        ...load(FOUR, 3, 0),
      ] },
    { say: "Each write goes to every acceptor of one column. Each acceptor gets half of the writes: 3 of 6.",
      do: [
        { op: "hide", id: ["row1", "row2"] },
        { op: "show", id: ["col1", "col2"] },
        { op: "msg", from: "l1", to: ["a1", "a4"], label: "3 Phase2a" },
        { op: "msg", from: "l1", to: ["a2", "a5"], label: "3 Phase2a" },
        ...load(FOUR, 3, 3),
      ] },
    { say: "To scale the reads, add a row: `a7` and `a8`. Now each acceptor gets one third of the reads, and the write count does not change.",
      do: [
        { op: "hide", id: ["col1", "col2"] },
        { op: "show", id: ["a7", "a8", "row1", "row2", "row3"] },
        { op: "mark", id: "a7", state: "new" },
        { op: "mark", id: "a8", state: "new" },
        ...load([...FOUR, "a7", "a8"], 2, 3),
      ] },
    { say: "The cost: a column is longer. It now has three acceptors, so each write asks three.",
      do: [
        { op: "hide", id: ["row1", "row2", "row3"] },
        { op: "lit", set: "one", ids: ["a1", "a4", "a7"], title: "column 1: write quorum of 3" },
        { op: "mark", id: "a7", state: "idle" },
        { op: "mark", id: "a8", state: "idle" },
        { op: "msg", from: "l1", to: ["a1", "a4", "a7"], label: "Phase2a" },
      ] },
    { say: "`a1` and `a4` answer, but `a7` is slow. The write waits for all three, so one slow acceptor delays it.",
      do: [
        { op: "msg", from: "a1", to: "l1", label: "Phase2b" },
        { op: "msg", from: "a4", to: "l1", label: "Phase2b" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "set", id: "a7", lines: ["slow"] },
      ] },
    { say: "Go back to two rows. To scale the writes, add a column, `a3` and `a6`: each acceptor gets one third of the writes, and the read count does not change.",
      do: [
        { op: "lit", set: "one", ids: null },
        { op: "hide", id: ["a7", "a8"] },
        { op: "show", id: ["a3", "a6", "col1", "col2", "col3"] },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a4", state: "idle" },
        { op: "mark", id: "a3", state: "new" },
        { op: "mark", id: "a6", state: "new" },
        ...load([...FOUR, "a3", "a6"], 3, 2),
      ] },
    { say: "The cost: a row is longer. It now has three acceptors, and a read waits for all three.",
      do: [
        { op: "hide", id: ["col1", "col2", "col3"] },
        { op: "lit", set: "one", ids: ["a1", "a2", "a3"], title: "row 1: read quorum of 3" },
        { op: "mark", id: "a3", state: "idle" },
        { op: "mark", id: "a6", state: "idle" },
        { op: "msg", from: "r", to: ["a1", "a2", "a3"], label: "PreRead⟨⟩", dashed: true },
      ] },
    { say: "Now the replicas. Three replicas share the six reads, but each replica executes all six writes.",
      do: [
        { op: "lit", set: "one", ids: null },
        { op: "show", id: ["r1", "r2", "r3"] },
        ...load(["r1", "r2", "r3"], 2, 6),
      ] },
    { say: "Add three replicas. Each one gets fewer reads, but it still executes all six writes.",
      do: [
        { op: "show", id: ["r4", "r5", "r6"] },
        { op: "mark", id: "r4", state: "new" },
        { op: "mark", id: "r5", state: "new" },
        { op: "mark", id: "r6", state: "new" },
        ...load(["r1", "r2", "r3", "r4", "r5", "r6"], 1, 6),
      ] },
  ],
};
export default scene;
