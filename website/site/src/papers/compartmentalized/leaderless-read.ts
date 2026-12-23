// The read path of Figure 7 of the paper (f = 1, a 2 x 2 grid). The logs and
// the late replica are our example: column 1 chose entries 0 and 2, column 2
// chose entry 1, and later entry 3.
import type { Cell, Scene } from "../../papers";

/** The log of a replica that executed the first `n` of `of` entries. */
const log = (n: number, of: number): Cell[] =>
  Array.from({ length: of }, (_, k) => ({ label: String(k), state: k < n ? "chosen" : "empty" }));

const scene: Scene = {
  title: "One row of acceptors, then one replica",
  grid: [3, 5],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [2, 0] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [0, 2] },
    { id: "r3", kind: "replica", label: "r3", at: [0, 3] },
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [1, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [2, 3] },
    { id: "c3", kind: "client", label: "c3", at: [1, 4] },
  ],
  groups: [
    { id: "row2", title: "row 2: read quorum", members: ["a3", "a4"], hidden: true },
    { id: "col1", title: "column 1: write quorum", members: ["a1", "a3"], hidden: true },
  ],
  steps: [
    { say: "Column 1 chose the write of entry 2. `r1` executed it and answered `c1`, so this write is complete, but `r3` is late.",
      do: [
        { op: "show", id: "col1" },
        { op: "mark", id: "col1", state: "quorum" },
        { op: "msg", from: "r1", to: "c1", label: "result of entry 2" },
        { op: "set", id: "a1", lines: ["votes: 0, 2"] },
        { op: "set", id: "a3", lines: ["votes: 0, 2"] },
        { op: "set", id: "a2", lines: ["votes: 1"] },
        { op: "set", id: "a4", lines: ["votes: 1"] },
        { op: "slots", id: "r1", cells: log(3, 4) },
        { op: "slots", id: "r2", cells: log(3, 4) },
        { op: "slots", id: "r3", cells: log(2, 4) },
      ] },
    { say: "Client `c3` wants to read. It asks every acceptor of one row, and it sends nothing to the leader.",
      do: [
        { op: "hide", id: "col1" },
        { op: "show", id: "row2" },
        { op: "msg", from: "c3", to: ["a3", "a4"], label: "PreRead⟨⟩" },
      ] },
    { say: "Acceptor `a4` voted last in entry 1. One answer is not a full row, so `c3` waits.",
      do: [
        { op: "msg", from: "a4", to: "c3", label: "PreReadAck⟨1⟩" },
        { op: "set", id: "a4", lines: ["votes: 1", "w = 1"] },
        { op: "set", id: "c3", lines: ["a4: 1", "a3: ?"] },
      ] },
    { say: "Acceptor `a3` voted last in entry 2. Now the row is full.",
      do: [
        { op: "msg", from: "a3", to: "c3", label: "PreReadAck⟨2⟩" },
        { op: "set", id: "a3", lines: ["votes: 0, 2", "w = 2"] },
        { op: "set", id: "c3", lines: ["a4: 1", "a3: 2"] },
        { op: "mark", id: "row2", state: "quorum" },
      ] },
    { say: "The client takes the maximum: `i = max(1, 2) = 2`. Row 2 crosses column 1 in `a3`, so the client learns of entry 2.",
      do: [
        { op: "set", id: "c3", lines: ["i = 2"] },
      ] },
    { say: "The client sends the read `x` and the index to one replica. It can be any replica.",
      do: [
        { op: "hide", id: "row2" },
        { op: "msg", from: "c3", to: "r3", label: "Read⟨x, 2⟩" },
      ] },
    { say: "Replica `r3` executed only up to entry 1. It holds the read.",
      do: [
        { op: "set", id: "r3", lines: ["x waits for 2"] },
      ] },
    { say: "Entry 2 arrives, and `r3` executes it. Now the read can run.",
      do: [
        { op: "msg", from: "l2", to: "r3", label: "chosen⟨2, y⟩" },
        { op: "slots", id: "r3", cells: log(3, 4) },
        { op: "set", id: "r3", lines: ["x can run"] },
      ] },
    { say: "Replica `r3` executes `x` and sends the result. The result includes the write of entry 2.",
      do: [
        { op: "msg", from: "r3", to: "c3", label: "result of x" },
        { op: "set", id: "r3", lines: [] },
      ] },
    { say: "What if `c3` asks `r2`, and `r2` is already at entry 3?",
      do: [
        { op: "slots", id: "r2", cells: log(4, 4) },
        { op: "set", id: "a2", lines: ["votes: 1, 3"] },
        { op: "set", id: "a4", lines: ["votes: 1, 3", "w = 3"] },
        { op: "msg", from: "c3", to: "r2", label: "Read⟨x, 2⟩" },
      ] },
    { say: "Entry 2 is executed there, so `r2` answers immediately. It does not matter that entry 3 is executed too.",
      do: [
        { op: "msg", from: "r2", to: "c3", label: "result of x" },
      ] },
  ],
};
export default scene;
