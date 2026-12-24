// The read path of sections 4.1 and 4.2 (f = 1). The paper has no figure for
// it: the watermarks and the replica that is late are our example. The leader
// and the proxy leaders have no part, so they are not drawn.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One batch of three reads",
  grid: [4, 5], // Row 2 is empty: it leaves room for the labels of two answers.
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "b1", kind: "batcher", label: "b1", at: [0, 1] },
    { id: "b2", kind: "batcher", label: "b2", at: [1, 1] },
    { id: "d1", kind: "unbatcher", label: "d1", at: [2, 1] },
    { id: "d2", kind: "unbatcher", label: "d2", at: [3, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 3] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 4] },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 4] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 3] },
    { id: "r2", kind: "replica", label: "r2", at: [3, 3] },
  ],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. Each acceptor keeps its vote watermark `w`, and replica `r2` is late: it executed the log only up to entry 4.",
      do: [
        { op: "set", id: "a1", lines: ["w = 4"] },
        { op: "set", id: "a2", lines: ["w = 5"] },
        { op: "set", id: "a4", lines: ["w = 4"] },
        { op: "set", id: "a5", lines: ["w = 5"] },
        { op: "set", id: "r1", lines: ["executed", "0 to 5"] },
        { op: "set", id: "r2", lines: ["executed", "0 to 4"] },
      ] },
    { say: "Three clients each send a read to batcher `b2`.",
      do: [
        { op: "msg", from: "c1", to: "b2", label: "x" },
        { op: "msg", from: "c2", to: "b2", label: "y" },
        { op: "msg", from: "c3", to: "b2", label: "z" },
        { op: "set", id: "b2", lines: ["x, y, z"] },
      ] },
    { say: "The batcher puts the three reads into one read batch `X`.",
      do: [{ op: "set", id: "b2", lines: ["X =", "[x,y,z]"] }] },
    { say: "Only now does it ask the acceptors. It sends `PreRead⟨⟩` to one full row, one time for the full batch.",
      do: [
        { op: "msg", from: "b2", to: ["a1", "a2"], label: "PreRead⟨⟩" },
        { op: "lit", set: "row", ids: ["a1", "a2"], title: "row 1" },
      ] },
    { say: "Each acceptor of the row answers with its vote watermark. The batcher takes the maximum, 5.",
      do: [
        { op: "msg", from: "a1", to: "b2", label: "PreReadAck⟨4⟩" },
        { op: "msg", from: "a2", to: "b2", label: "PreReadAck⟨5⟩" },
        { op: "set", id: "b2", lines: ["X =", "[x,y,z]", "i = 5"] },
      ] },
    { say: "It sends the full batch to one replica.",
      do: [
        { op: "msg", from: "b2", to: "r2", label: "Read⟨X, 5⟩" },
        { op: "set", id: "r2", lines: ["executed", "0 to 4", "X waits"] },
      ] },
    { say: "Replica `r2` executed only up to entry 4, so the reads wait. Then entry 5 arrives (not drawn), and `r2` executes it.",
      do: [{ op: "set", id: "r2", lines: ["executed", "0 to 5"] }] },
    { say: "Now `r2` executes all reads of `X`. It puts the results into one batch.",
      do: [{ op: "set", id: "r2", lines: ["executed", "0 to 5", "x',y',z'"] }] },
    { say: "It sends one result batch to an unbatcher.",
      do: [
        { op: "msg", from: "r2", to: "d1", label: "[x', y', z']" },
        { op: "set", id: "d1", lines: ["x',y',z'"] },
      ] },
    { say: "The unbatcher sends each result to its client. The leader has no work, so it is not in this drawing.",
      do: [
        { op: "msg", from: "d1", to: "c1", label: "x'" },
        { op: "msg", from: "d1", to: "c2", label: "y'" },
        { op: "msg", from: "d1", to: "c3", label: "z'" },
        { op: "set", id: "d1", lines: ["sent 3"] },
      ] },
  ],
};
export default scene;
