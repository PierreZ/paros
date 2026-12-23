// The case "x and y are both reads" of the proof in section 3.5, on the 2 x 2
// grid of the paper. The votes are our example: column 1 chose entries 0 and 2,
// column 2 chose entry 1.
import type { StageScene } from "../../papers";

const scene: StageScene = {
  title: "A read, then a read",
  grid: [3, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [1, 2] },
    { id: "a5", kind: "acceptor", label: "a5", at: [2, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [0, 3] },
    { id: "c2", kind: "client", label: "c2", at: [1, 3] },
  ],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. In our example, `c1` reads from log entry 2 through `r1` (the request is not drawn), and its read `x` ends: `i = 2`.",
      do: [
        { op: "msg", from: "r1", to: "c1", label: "result of x" },
        { op: "set", id: "c1", lines: ["x ended", "i = 2"] },
        { op: "set", id: "r1", lines: ["at entry 2"] },
        { op: "set", id: "r2", lines: ["at entry 2"] },
        { op: "set", id: "a1", lines: ["votes: 0, 2"] },
        { op: "set", id: "a4", lines: ["votes: 0, 2"] },
        { op: "set", id: "a2", lines: ["votes: 1"] },
        { op: "set", id: "a5", lines: ["votes: 1"] },
      ] },
    { say: "So the command of entry 2 is chosen. Every acceptor of one column voted for it: here `a1` and `a4`.",
      do: [{ op: "lit", set: "w", ids: ["a1", "a4"], title: "write quorum of entry 2" }] },
    { say: "Now `c2` begins the read `y`. It sends `PreRead⟨⟩` to every acceptor of one row: `a4` and `a5`.",
      do: [
        { op: "msg", from: "c2", to: ["a4", "a5"], label: "PreRead⟨⟩" },
        { op: "lit", set: "r", ids: ["a4", "a5"], title: "read quorum of y" },
        { op: "set", id: "c2", lines: ["y began"] },
      ] },
    { say: "The two quorums meet in `a4`. It voted in entry 2, so its vote watermark, the largest entry in which it voted, is 2 or more." },
    { say: "Both acceptors answer with their vote watermark. The maximum is 2.",
      do: [
        { op: "msg", from: "a4", to: "c2", label: "PreReadAck⟨2⟩" },
        { op: "msg", from: "a5", to: "c2", label: "PreReadAck⟨1⟩" },
        { op: "set", id: "c2", lines: ["max(2, 1)", "= 2"] },
      ] },
    { say: "Client `c2` sends the read and this index to any replica.",
      do: [{ op: "msg", from: "c2", to: "r2", label: "Read⟨y, 2⟩" }] },
    { say: "Replica `r2` answers only after it executed entry 2. So `y` reads from an entry `j` with `j ≥ 2`, and here `j = 2`.",
      do: [
        { op: "msg", from: "r2", to: "c2", label: "result of y" },
        { op: "set", id: "c2", lines: ["y ended", "j = 2"] },
      ] },
    { say: "What if `c2` asked the other row? It meets the same column too, in `a1`.",
      do: [{ op: "lit", set: "r", ids: ["a1", "a2"], title: "the other row" }] },
  ],
};
export default scene;
