// The case "x is a write and y is a read" of the proof in section 3.5, on the
// 2 x 2 grid of the paper. The votes and the late replica are our example.
import type { StageScene } from "../../papers";

const scene: StageScene = {
  title: "A write, then a read",
  grid: [3, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [1, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [1, 2] },
    { id: "a5", kind: "acceptor", label: "a5", at: [2, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [0, 3] },
    { id: "c2", kind: "client", label: "c2", at: [1, 3] },
  ],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. Client `c1` began a write `x` (the leader is not drawn), and proxy leader `l1` asks every acceptor of column 2 to vote for it in entry 3.",
      do: [
        { op: "msg", from: "l1", to: ["a2", "a5"], label: "Phase2a⟨3, x⟩" },
        { op: "set", id: "c1", lines: ["x began"] },
        { op: "set", id: "r1", lines: ["at entry 2"] },
        { op: "set", id: "r2", lines: ["at entry 2"] },
        { op: "set", id: "a1", lines: ["votes: 0, 2"] },
        { op: "set", id: "a4", lines: ["votes: 0, 2"] },
        { op: "set", id: "a2", lines: ["votes: 1"] },
        { op: "set", id: "a5", lines: ["votes: 1"] },
      ] },
    { say: "Every acceptor of the column voted. So `x` is chosen in entry 3.",
      do: [
        { op: "msg", from: "a2", to: "l1", label: "Phase2b⟨3, x⟩" },
        { op: "msg", from: "a5", to: "l1", label: "Phase2b⟨3, x⟩" },
        { op: "set", id: "a2", lines: ["votes: 1, 3"] },
        { op: "set", id: "a5", lines: ["votes: 1, 3"] },
        { op: "lit", set: "w", ids: ["a2", "a5"], title: "write quorum of entry 3" },
      ] },
    { say: "Replica `r1` learns the command and executes it. Replica `r2` is late.",
      do: [{ op: "msg", from: "l1", to: "r1", label: "chosen⟨3, x⟩" }, { op: "set", id: "r1", lines: ["at entry 3"] }] },
    { say: "Replica `r1` answers `c1`, and the write `x` ends: `i = 3`.",
      do: [{ op: "msg", from: "r1", to: "c1", label: "result of x" }, { op: "set", id: "c1", lines: ["x ended", "i = 3"] }] },
    { say: "Now `c2` begins the read `y`. It asks every acceptor of row 2, and this row meets the column in `a5`.",
      do: [
        { op: "msg", from: "c2", to: ["a4", "a5"], label: "PreRead⟨⟩" },
        { op: "lit", set: "r", ids: ["a4", "a5"], title: "read quorum of y" },
        { op: "set", id: "c2", lines: ["y began"] },
      ] },
    { say: "Acceptor `a5` voted in entry 3, so the maximum is 3.",
      do: [
        { op: "msg", from: "a4", to: "c2", label: "PreReadAck⟨2⟩" },
        { op: "msg", from: "a5", to: "c2", label: "PreReadAck⟨3⟩" },
        { op: "set", id: "c2", lines: ["max(2, 3)", "= 3"] },
      ] },
    { say: "The client asks the late replica. It must wait for entry 3.",
      do: [{ op: "msg", from: "c2", to: "r2", label: "Read⟨y, 3⟩" }, { op: "set", id: "r2", lines: ["at entry 2", "y waits"] }] },
    { say: "Entry 3 arrives, and `r2` executes `x`.",
      do: [{ op: "msg", from: "l1", to: "r2", label: "chosen⟨3, x⟩" }, { op: "set", id: "r2", lines: ["at entry 3"] }] },
    { say: "Now `r2` executes `y` and answers. The read sees the write: `i = 3 ≤ j = 3`.",
      do: [{ op: "msg", from: "r2", to: "c2", label: "result of y" }, { op: "set", id: "c2", lines: ["y ended", "j = 3"] }] },
  ],
};
export default scene;
