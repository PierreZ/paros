// Figure 5 of the paper (f = 1, a grid of 2 x 3), then two more commands. The
// columns side by side are frames; the quorum that somebody asks is lit, so a
// row shows where it crosses the columns. acceptor-grid-leader.ts goes on.
import type { Scene } from "../../papers";

const ROW1 = ["a1", "a2", "a3"], ROW2 = ["a4", "a5", "a6"];
const COLUMNS = ["col1", "col2", "col3"];

const scene: Scene = {
  title: "A command fills a column",
  grid: [3, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [1, 0] },
    { id: "r", kind: "replica", label: "r1, r2", at: [2, 0] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [0, 1] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1] },
    { id: "l3", kind: "proxy-leader", label: "l3", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 3] },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 3] },
    { id: "a6", kind: "acceptor", label: "a6", at: [2, 3] },
  ],
  groups: [
    { id: "col1", title: "column 1: write", members: ["a1", "a4"] },
    { id: "col2", title: "column 2: write", members: ["a2", "a5"] },
    { id: "col3", title: "column 3: write", members: ["a3", "a6"] },
  ],
  steps: [
    { say: "Six acceptors in 2 rows and 3 columns. Each column is a write quorum, for Phase 2: `{a1, a4}`, `{a2, a5}` and `{a3, a6}`." },
    { say: "Each row is a read quorum, for Phase 1. Row 1, `{a1, a2, a3}`, crosses every column.",
      do: [
        { op: "lit", set: "row", ids: ROW1, title: "row 1: read quorum" },
      ] },
    { say: "Row 2, `{a4, a5, a6}`, is the other read quorum. It crosses every column too.",
      do: [
        { op: "lit", set: "row", ids: ROW2, title: "row 2: read quorum" },
      ] },
    { say: "A client sent command `x` to the leader. The leader gives `x` log entry 0 and sends it to one proxy leader.",
      do: [
        { op: "hide", id: COLUMNS },
        { op: "lit", set: "row", ids: null },
        { op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "Phase 2: the proxy leader selects one column and asks every acceptor of it. It asks no other acceptor.",
      do: [
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: write quorum" },
        { op: "msg", from: "l2", to: ["a1", "a4"], label: "Phase2a⟨0, x⟩" },
        { op: "set", id: "l2", lines: ["votes: 0 of 2"] },
      ] },
    { say: "`a1` votes. This is not sufficient: the column must be full.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, x⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "set", id: "a1", lines: ["0:x"] },
        { op: "set", id: "l2", lines: ["votes: 1 of 2"] },
      ] },
    { say: "`a4` votes too. Column 1 is full, so `x` is chosen, and the other four acceptors did nothing.",
      do: [
        { op: "msg", from: "a4", to: "l2", label: "Phase2b⟨0, x⟩" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "set", id: "a4", lines: ["0:x"] },
        { op: "mark", id: "l2", state: "chosen" },
        { op: "set", id: "l2", lines: ["votes: 2 of 2"] },
      ] },
    { say: "The proxy leader tells the replicas.",
      do: [
        { op: "msg", from: "l2", to: "r", label: "chosen⟨0, x⟩" },
        { op: "set", id: "r", lines: ["executed x"] },
      ] },
    { say: "One replica, `r1`, sends the result to the client.",
      do: [
        { op: "msg", from: "r", to: "c1", label: "result of x" },
      ] },
    { say: "The next command, `y`, gets entry 1. The leader sends it to a different proxy leader.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "Phase2a⟨1, y⟩" },
        { op: "lit", set: "column", ids: null },
        { op: "show", id: "col1" },
        { op: "title", id: "col1", title: "entry 0" },
        { op: "mark", id: "col1", state: "quorum" },
      ] },
    { say: "This proxy leader selects column 2, and asks its two acceptors.",
      do: [
        { op: "msg", from: "l1", to: ["a2", "a5"], label: "Phase2a⟨1, y⟩" },
        { op: "lit", set: "column", ids: ["a2", "a5"], title: "column 2: write quorum" },
      ] },
    { say: "Both vote. Column 2 is full, so `y` is chosen.",
      do: [
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨1, y⟩" },
        { op: "msg", from: "a5", to: "l1", label: "Phase2b⟨1, y⟩" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a5", state: "voted" },
        { op: "set", id: "a2", lines: ["1:y"] },
        { op: "set", id: "a5", lines: ["1:y"] },
        { op: "mark", id: "l1", state: "chosen" },
        { op: "set", id: "l1", lines: ["votes: 2 of 2"] },
      ] },
    { say: "Command `z` gets entry 2, and it uses column 3.",
      do: [
        { op: "msg", from: "p1", to: "l3", label: "Phase2a⟨2, z⟩" },
        { op: "lit", set: "column", ids: null },
        { op: "show", id: "col2" },
        { op: "title", id: "col2", title: "entry 1" },
        { op: "mark", id: "col2", state: "quorum" },
      ] },
    { do: [
        { op: "msg", from: "l3", to: ["a3", "a6"], label: "Phase2a⟨2, z⟩" },
        { op: "lit", set: "column", ids: ["a3", "a6"], title: "column 3: write quorum" },
      ] },
    { say: "`z` is chosen too. There were three commands, and each acceptor voted for only one of them: 1/3.",
      do: [
        { op: "msg", from: "a3", to: "l3", label: "Phase2b⟨2, z⟩" },
        { op: "msg", from: "a6", to: "l3", label: "Phase2b⟨2, z⟩" },
        { op: "lit", set: "column", ids: null },
        { op: "show", id: "col3" },
        { op: "title", id: "col3", title: "entry 2" },
        { op: "mark", id: "col3", state: "quorum" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "a6", state: "voted" },
        { op: "set", id: "a3", lines: ["2:z"] },
        { op: "set", id: "a6", lines: ["2:z"] },
        { op: "mark", id: "l3", state: "chosen" },
        { op: "set", id: "l3", lines: ["votes: 2 of 2"] },
      ] },
  ],
};
export default scene;
