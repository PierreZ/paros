// Section 3.4, the leaderless read, beside the leases of section 9. The 2 x 2 grid
// and the log entries 3 and 4 are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A read with no lease and no clock",
  grid: [3, 4], // Row 2 is empty: it leaves room for the labels of two answers.
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 1] },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 1] },
    { id: "c1", kind: "client", label: "c1", at: [1, 3] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 3] },
  ],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. Column 1 voted last in log entry 3, and column 2 in entry 4.",
      do: [
        { op: "set", id: "a1", lines: ["voted: 3"] },
        { op: "set", id: "a4", lines: ["voted: 3"] },
        { op: "set", id: "a2", lines: ["voted: 4"] },
        { op: "set", id: "a5", lines: ["voted: 4"] },
        { op: "set", id: "r1", lines: ["executed", "0 to 3"] },
      ] },
    { say: "The client sends `PreRead⟨⟩` to every acceptor of one row, a read quorum. This uses no clock.",
      do: [
        { op: "lit", set: "R", ids: ["a4", "a5"], title: "row 2: read quorum" },
        { op: "msg", from: "c1", to: ["a4", "a5"], label: "PreRead⟨⟩" },
      ] },
    { say: "Each one answers with its vote watermark: the largest log entry in which it voted.",
      do: [
        { op: "msg", from: "a4", to: "c1", label: "PreReadAck⟨3⟩" },
        { op: "msg", from: "a5", to: "c1", label: "PreReadAck⟨4⟩" },
        { op: "set", id: "c1", lines: ["maximum: 4"] },
      ] },
    { say: "The client sends its read `x` to any one replica, with the maximum. This replica executed only up to entry 3, so the read waits.",
      do: [
        { op: "msg", from: "c1", to: "r1", label: "Read⟨x, 4⟩" },
        { op: "set", id: "r1", lines: ["executed", "0 to 3", "x waits: 4"] },
      ] },
    { say: "Log entry 4 arrives (not drawn), and the replica executes it.",
      do: [
        { op: "set", id: "r1", lines: ["executed", "0 to 4"] },
      ] },
    { say: "Then it executes the read and answers. No leader, no lease and no clock has a part in this.",
      do: [
        { op: "msg", from: "r1", to: "c1", label: "result" },
        { op: "set", id: "c1", lines: ["result"] },
      ] },
  ],
};
export default scene;
