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
    { id: "a3", kind: "acceptor", label: "a3", at: [1, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [2, 3] },
    { id: "c3", kind: "client", label: "c3", at: [1, 4] },
  ],
  groups: [
    { id: "row2", title: "row 2: read quorum", members: ["a3", "a4"], hidden: true },
    { id: "col1", title: "column 1: write quorum", members: ["a1", "a3"], hidden: true },
  ],
  steps: [
    { say: "All replicas hold the same state. Client `c1` sends a write to the leader.",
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
        { op: "show", id: "col1" },
        { op: "msg", from: "l2", to: ["a1", "a3"], label: "Phase2a⟨0, v=1⟩" },
      ] },
    { say: "Both acceptors of the column vote. The write is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, v=1⟩" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b⟨0, v=1⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "col1", state: "quorum" },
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
    { say: "What if only `r1` executed the write? The states of the replicas become different, so every replica must execute every write.",
      do: [
        { op: "hide", id: "col1" },
        { op: "set", id: "r2", lines: ["v = 0: wrong"] }, // v2: hot (r2 and r3)
        { op: "set", id: "r3", lines: ["v = 0: wrong"] },
      ] },
    { say: "Back to the right state. Now `r3` executes two reads, `A` and `B`: in one order or the other, the state stays the same.",
      do: [
        { op: "set", id: "r2", lines: ["v = 1"] },
        { op: "set", id: "r3", lines: ["A, B: v = 1", "B, A: v = 1"] },
      ] },
    { say: "So a read goes around the leader. Client `c3` first asks every acceptor of one row, a read quorum.",
      do: [
        { op: "show", id: "row2" },
        { op: "set", id: "r3", lines: ["v = 1"] },
        { op: "msg", from: "c3", to: ["a3", "a4"], label: "PreRead⟨⟩" },
      ] },
    { say: "Both acceptors of the row answer. The next page shows what the answers say.",
      do: [
        { op: "msg", from: "a3", to: "c3", label: "PreReadAck" },
        { op: "msg", from: "a4", to: "c3", label: "PreReadAck" },
        { op: "mark", id: "row2", state: "quorum" },
      ] },
    { say: "Then the client sends the read to one replica.",
      do: [
        { op: "msg", from: "c3", to: "r3", label: "Read" },
      ] },
    { say: "That replica executes the read alone and sends the result.",
      do: [
        { op: "msg", from: "r3", to: "c3", label: "result" },
      ] },
    { say: "The two paths are separate. The leader, the proxy leaders, `r1` and `r2` did no work for the read.",
      do: [
        { op: "show", id: "col1" },
        { op: "set", id: "p1", lines: ["reads: 0"] }, // v2: meter
        { op: "set", id: "l2", lines: ["reads: 0"] },
        { op: "set", id: "r1", lines: ["v = 1", "reads: 0"] },
        { op: "set", id: "r2", lines: ["v = 1", "reads: 0"] },
        { op: "set", id: "r3", lines: ["v = 1", "reads: 1"] },
      ] },
  ],
};
export default scene;
