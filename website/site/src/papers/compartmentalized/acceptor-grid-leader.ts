// Section 3.2: a new leader, and a failed acceptor, on the grid of Figure 5.
// Both runs are our examples of the rule. The first starts with the votes at the
// end of acceptor-grid.ts.
import type { Op, Scene } from "../../papers";

const ROW2 = ["a4", "a5", "a6"];
const COLUMNS = ["col1", "col2", "col3"];
const VOTES = { a1: "0:x", a2: "1:y", a3: "2:z", a4: "0:x", a5: "1:y", a6: "2:z" };

const scene: Scene = {
  title: "A new leader reads a row",
  grid: [3, 4],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 2] },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 2] },
    { id: "a6", kind: "acceptor", label: "a6", at: [2, 2] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 3] },
  ],
  groups: [
    { id: "col1", title: "entry 0", members: ["a1", "a4"] },
    { id: "col2", title: "entry 1", members: ["a2", "a5"] },
    { id: "col3", title: "entry 2", members: ["a3", "a6"] },
  ],
  steps: [
    { say: "The same grid, after its three commands: `x`, `y` and `z` are chosen, each in one column. The two runs here are our example.",
      do: Object.entries(VOTES).flatMap(([id, vote]): Op[] => [
        { op: "set", id, lines: [vote] },
        { op: "mark", id, state: "voted" },
      ]) },
    { say: "The leader fails.",
      do: [{ op: "mark", id: "p1", state: "down" }] },
    { say: "The new leader, `p2`, must find what is chosen. In Phase 1 it asks every acceptor of one row.",
      do: [
        { op: "msg", from: "p2", to: ROW2, label: "Phase1a" },
        { op: "lit", set: "row", ids: ROW2, title: "row 2: read quorum" },
        { op: "set", id: "p2", lines: ["new leader"] },
      ] },
    { say: "Row 2 is full. It crosses every column: `a4` knows `x`, `a5` knows `y` and `a6` knows `z`, so nothing is lost.",
      do: [
        ...ROW2.map((from): Op => ({ op: "msg", from, to: "p2", label: "Phase1b" })),
        { op: "set", id: "p2", lines: ["0:x 1:y 2:z"] },
      ] },
    { say: "Why does the new leader not ask a column? Column 1 knows only `x`, and it says nothing of `y` and `z`.",
      do: [
        { op: "hide", id: COLUMNS },
        { op: "lit", set: "row", ids: null },
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: no y, no z" },
        { op: "set", id: "p2", lines: ["0:x 1:? 2:?"] },
      ] },
    { say: "Another run, from the start: `a2` fails. Row 1 and column 2 cannot be full.",
      do: [
        { op: "lit", set: "column", ids: null },
        { op: "mark", id: "p1", state: "idle" },
        { op: "set", id: "p2", lines: [] },
        ...Object.keys(VOTES).flatMap((id): Op[] => [
          { op: "set", id, lines: [] },
          { op: "mark", id, state: id === "a2" ? "down" : "idle" },
        ]),
      ] },
    { say: "Column 1, column 3 and row 2 can still be full. So commands and a new leader still have a quorum.",
      do: [
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: write quorum" },
        { op: "lit", set: "column 3", ids: ["a3", "a6"], title: "column 3: write quorum" },
        { op: "lit", set: "row", ids: ROW2, title: "row 2: read quorum" },
      ] },
  ],
};
export default scene;
