// Figure 7 of the paper (f = 1, a 2 x 2 grid): the write path, then the read
// path. The register `v` and the two "what if" steps are our examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The write path and the read path",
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
  paths: ["write path", "read path"],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. All replicas hold `v = 0` (our example), and client `c1` sends a write to the leader.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "write v=1" },
        { op: "set", id: "r1", lines: ["v = 0"] },
        { op: "set", id: "r2", lines: ["v = 0"] },
        { op: "set", id: "r3", lines: ["v = 0"] },
      ] },
    { say: "The leader puts the write in log entry 0. It sends one message to one proxy leader.",
      do: [
        { op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, v=1⟩" },
        { op: "set", id: "p1", lines: ["next entry: 1"] },
      ] },
    { say: "Phase 2: the proxy leader asks every acceptor of one column, a write quorum.",
      do: [
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: write quorum" },
        { op: "msg", from: "l2", to: ["a1", "a4"], label: "Phase2a⟨0, v=1⟩" },
      ] },
    { say: "Both acceptors of the column vote. The write is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, v=1⟩" },
        { op: "msg", from: "a4", to: "l2", label: "Phase2b⟨0, v=1⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "l2", state: "chosen" },
      ] },
    { say: "The proxy leader tells every replica. Each replica executes the write.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨0, v=1⟩" },
        { op: "set", id: "r1", lines: ["v = 1"] },
        { op: "set", id: "r2", lines: ["v = 1"] },
        { op: "set", id: "r3", lines: ["v = 1"] },
      ] },
    { say: "One replica sends the result to the client.",
      do: [
        { op: "msg", from: "r1", to: "c1", label: "result" },
      ] },
    { say: "Our example: what if only `r1` executed the write? The states of the replicas become different, so every replica must execute every write.",
      do: [
        { op: "lit", set: "column", ids: null },
        { op: "set", id: "r2", lines: ["v = 0: wrong"] },
        { op: "set", id: "r3", lines: ["v = 0: wrong"] },
      ] },
    { say: "Back to the right state. Now `r3` executes two reads, `A` and `B`: in one order or the other, the state stays the same.",
      do: [
        { op: "set", id: "r2", lines: ["v = 1"] },
        { op: "set", id: "r3", lines: ["A, B: v = 1", "B, A: v = 1"] },
      ] },
    { say: "So a read goes around the leader. Client `c3` first asks every acceptor of one row, a read quorum.",
      do: [
        { op: "lit", set: "row", ids: ["a4", "a5"], title: "row 2: read quorum" },
        { op: "set", id: "r3", lines: ["v = 1"] },
        { op: "msg", from: "c3", to: ["a4", "a5"], label: "PreRead⟨⟩", dashed: true },
      ] },
    { say: "Both acceptors of the row answer. The next page shows what the answers say.",
      do: [
        { op: "msg", from: "a4", to: "c3", label: "PreReadAck", dashed: true },
        { op: "msg", from: "a5", to: "c3", label: "PreReadAck", dashed: true },
      ] },
    { say: "Then the client sends the read to one replica.",
      do: [
        { op: "msg", from: "c3", to: "r3", label: "Read", dashed: true },
      ] },
    { say: "That replica executes the read alone and sends the result.",
      do: [
        { op: "msg", from: "r3", to: "c3", label: "result", dashed: true },
      ] },
    { say: "The write path again, as in Figure 7: the numbers are the order of the messages. It uses the leader and every replica.",
      do: [
        { op: "lit", set: "row", ids: null },
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: write quorum" },
        { op: "msg", from: "c1", to: "p1", label: "1" },
        { op: "msg", from: "p1", to: "l2", label: "2" },
        { op: "msg", from: "l2", to: ["a1", "a4"], label: "3" },
        { op: "msg", from: "a1", to: "l2", label: "4" },
        { op: "msg", from: "a4", to: "l2", label: "4" },
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "5" },
        { op: "msg", from: "r1", to: "c1", label: "6" },
      ] },
    { say: "The read path again. The leader, the proxy leader, `r1` and `r2` have no work for the read.",
      do: [
        { op: "lit", set: "column", ids: null },
        { op: "lit", set: "row", ids: ["a4", "a5"], title: "row 2: read quorum" },
        { op: "msg", from: "c3", to: ["a4", "a5"], label: "1", dashed: true },
        { op: "msg", from: "a4", to: "c3", label: "2", dashed: true },
        { op: "msg", from: "a5", to: "c3", label: "2", dashed: true },
        { op: "msg", from: "c3", to: "r3", label: "3", dashed: true },
        { op: "msg", from: "r3", to: "c3", label: "4", dashed: true },
      ] },
  ],
};
export default scene;
