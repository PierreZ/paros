// Figure 19 of the paper (f = 1). Only the batcher and the proxy leader of
// this batch are drawn. The second batch (r1, d1) is our example.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "An unbatcher sends the results",
  grid: [4, 5],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "d1", kind: "unbatcher", label: "d1", at: [0, 1] },
    { id: "d2", kind: "unbatcher", label: "d2", at: [1, 1] },
    { id: "d3", kind: "unbatcher", label: "d3", at: [2, 1], hidden: true },
    { id: "b1", kind: "batcher", label: "b1", at: [3, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 2] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 2] },
    { id: "p1", kind: "leader", label: "p1", at: [3, 2] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 3] },
    { id: "a1", kind: "acceptor", label: "a1", at: [2, 3] },
    { id: "a2", kind: "acceptor", label: "a2", at: [3, 3] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 4] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 4] },
  ],
  groups: [{ id: "col1", title: "column 1", members: ["a1", "a3"], hidden: true }],
  steps: [
    { say: "Three clients send commands to batcher `b1`. It makes one batch for the leader.",
      do: [
        { op: "msg", from: "c1", to: "b1", label: "x" },
        { op: "msg", from: "c2", to: "b1", label: "y" },
        { op: "msg", from: "c3", to: "b1", label: "z" },
        { op: "set", id: "b1", lines: ["x, y, z"] },
      ] },
    { do: [
        { op: "msg", from: "b1", to: "p1", label: "[x,y,z]" },
        { op: "set", id: "b1", lines: ["empty"] },
      ] },
    { say: "The leader gives the batch log entry 0 and sends it to a proxy leader.",
      do: [
        { op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, [x,y,z]⟩" },
        { op: "set", id: "p1", lines: ["0: [x,y,z]"] },
        { op: "show", id: "col1" },
      ] },
    { say: "One full column votes. The batch is chosen.",
      do: [{ op: "msg", from: "l2", to: ["a1", "a3"], label: "Phase2a⟨0, [x,y,z]⟩" }] },
    { do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, [x,y,z]⟩" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b⟨0, [x,y,z]⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "col1", state: "quorum" },
        { op: "mark", id: "l2", state: "chosen" },
      ] },
    { say: "Every replica receives the batch and executes it.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨0, [x,y,z]⟩" },
        { op: "set", id: "r1", lines: ["did x,y,z"] },
        { op: "set", id: "r2", lines: ["did x,y,z"] },
        { op: "set", id: "r3", lines: ["did x,y,z"] },
      ] },
    { say: "Replica `r2` answers this batch. It puts the three results `x'`, `y'` and `z'` into one result batch.",
      do: [{ op: "set", id: "r2", lines: ["did x,y,z", "x',y',z'"] }] },
    // v2: meter (the messages that r2 and d2 send)
    { say: "Replica `r2` sends one message to an unbatcher that it selects at random.",
      do: [
        { op: "msg", from: "r2", to: "d2", label: "[x', y', z']" },
        { op: "set", id: "r2", lines: ["did x,y,z", "sent 1"] },
        { op: "set", id: "d2", lines: ["x',y',z'"] },
      ] },
    { say: "The unbatcher opens the batch and sends each result to its client.",
      do: [
        { op: "msg", from: "d2", to: "c1", label: "x'" },
        { op: "msg", from: "d2", to: "c2", label: "y'" },
        { op: "msg", from: "d2", to: "c3", label: "z'" },
        { op: "set", id: "d2", lines: ["sent 3"] },
      ] },
    { say: "The next batch can go to a different unbatcher. No unbatcher needs to know the others.",
      do: [
        { op: "msg", from: "r1", to: "d1", label: "results of entry 1" },
        { op: "set", id: "r1", lines: ["did x,y,z", "sent 1"] },
      ] },
    { do: [
        { op: "msg", from: "d1", to: ["c1", "c2", "c3"], label: "result" },
        { op: "set", id: "d1", lines: ["sent 3"] },
      ] },
    { say: "If the load grows, add unbatchers.",
      do: [{ op: "show", id: "d3" }, { op: "mark", id: "d3", state: "new" }] },
  ],
};
export default scene;
