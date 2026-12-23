// The read path of Figure 7 of the paper (f = 1, a 2 x 2 grid). The logs and
// the late replica are our example: column 1 chose entries 0 and 2, column 2
// chose entry 1, and later entry 3.
import type { Cell, Scene } from "../../papers";

/** The log of a replica that executed the first `n` of `of` entries. */
const log = (n: number, of: number): Cell[] =>
  Array.from({ length: of }, (_, k) => ({ label: String(k), state: k < n ? "executed" : "empty" }));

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
    { id: "a4", kind: "acceptor", label: "a4", at: [1, 3] },
    { id: "a5", kind: "acceptor", label: "a5", at: [2, 3] },
    { id: "c3", kind: "client", label: "c3", at: [1, 4] },
  ],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. In our example, column 1 voted in entries 0 and 2, and column 2 voted in entry 1.",
      do: [
        { op: "set", id: "a1", lines: ["votes: 0, 2"] },
        { op: "set", id: "a4", lines: ["votes: 0, 2"] },
        { op: "set", id: "a2", lines: ["votes: 1"] },
        { op: "set", id: "a5", lines: ["votes: 1"] },
      ] },
    { say: "Replicas `r1` and `r2` executed entries 0, 1 and 2. Replica `r3` is late: it did not receive entry 2.",
      do: [
        { op: "slots", id: "r1", cells: log(3, 4) },
        { op: "slots", id: "r2", cells: log(3, 4) },
        { op: "slots", id: "r3", cells: log(2, 4) },
      ] },
    { say: "Entry 2 holds a write of `c1` (the request is not drawn). Replica `r1` sends the result, so this write is complete.",
      do: [
        { op: "msg", from: "r1", to: "c1", label: "result of entry 2" },
      ] },
    { say: "Client `c3` wants to read. It asks every acceptor of one row, and it sends nothing to the leader.",
      do: [
        { op: "lit", set: "row", ids: ["a4", "a5"], title: "row 2: read quorum" },
        { op: "msg", from: "c3", to: ["a4", "a5"], label: "PreRead⟨⟩" },
      ] },
    { say: "Acceptor `a5` voted last in entry 1. One answer is not a full row, so `c3` waits.",
      do: [
        { op: "msg", from: "a5", to: "c3", label: "PreReadAck⟨1⟩" },
        { op: "set", id: "a5", lines: ["votes: 1", "w = 1"] },
        { op: "set", id: "c3", lines: ["a5: 1", "a4: ?"] },
      ] },
    { say: "Acceptor `a4` voted last in entry 2. Now the row is full.",
      do: [
        { op: "msg", from: "a4", to: "c3", label: "PreReadAck⟨2⟩" },
        { op: "set", id: "a4", lines: ["votes: 0, 2", "w = 2"] },
        { op: "set", id: "c3", lines: ["a5: 1", "a4: 2"] },
      ] },
    { say: "The client takes the maximum: `i = max(1, 2) = 2`. Row 2 crosses column 1 in `a4`, so the client learns of entry 2.",
      do: [
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: write quorum" },
        { op: "set", id: "c3", lines: ["i = 2"] },
      ] },
    { say: "The client sends the read `x` and the index to one replica. It can be any replica.",
      do: [
        { op: "lit", set: "column", ids: null },
        { op: "lit", set: "row", ids: null },
        { op: "msg", from: "c3", to: "r3", label: "Read⟨x, 2⟩" },
      ] },
    { say: "Replica `r3` executed only up to entry 1. So the read waits.",
      do: [
        { op: "set", id: "r3", lines: ["x waits for 2"] },
      ] },
    { say: "Entry 2 arrives, and `r3` executes it. Now the read does not have to wait.",
      do: [
        { op: "msg", from: "l2", to: "r3", label: "chosen⟨2, y⟩" },
        { op: "slots", id: "r3", cells: log(3, 4) },
        { op: "set", id: "r3", lines: ["x is ready"] },
      ] },
    { say: "Replica `r3` executes `x` and sends the result. The result includes the write of entry 2.",
      do: [
        { op: "msg", from: "r3", to: "c3", label: "result of x" },
        { op: "set", id: "r3", lines: [] },
      ] },
    { say: "After the client got its answers, entry 3 was chosen (its messages are not drawn). Replica `r2` already executed it.",
      do: [
        { op: "set", id: "a2", lines: ["votes: 1, 3"] },
        { op: "set", id: "a4", lines: ["votes: 0, 2"] },
        { op: "set", id: "a5", lines: ["votes: 1, 3"] },
        { op: "slots", id: "r2", cells: log(4, 4) },
      ] },
    { say: "What if the client asks `r2`, and not `r3`? The index in its message is still 2.",
      do: [
        { op: "msg", from: "c3", to: "r2", label: "Read⟨x, 2⟩" },
      ] },
    { say: "Replica `r2` executed entry 2, so it answers immediately. This is safe, although it executed entry 3 too.",
      do: [
        { op: "msg", from: "r2", to: "c3", label: "result of x" },
      ] },
  ],
};
export default scene;
