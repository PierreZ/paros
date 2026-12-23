// Figure 18 of the paper (f = 1). Only the proxy leader of this batch is
// drawn. The meter of p1 counts the messages that it receives, against the 3
// that it would receive for the first batch with no batcher. The case of the timeout (client c4) is our example of the rule.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A batcher makes the batch",
  grid: [4, 5],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "c4", kind: "client", label: "c4", at: [3, 0] },
    { id: "b1", kind: "batcher", label: "b1", at: [0, 1] },
    { id: "b2", kind: "batcher", label: "b2", at: [1, 1] },
    { id: "b3", kind: "batcher", label: "b3", at: [2, 1] },
    { id: "b4", kind: "batcher", label: "b4", at: [3, 1], hidden: true },
    { id: "r1", kind: "replica", label: "r1", at: [0, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 2] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 2] },
    { id: "p1", kind: "leader", label: "p1", at: [3, 2] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 3] },
    { id: "a1", kind: "acceptor", label: "a1", at: [2, 3] },
    { id: "a2", kind: "acceptor", label: "a2", at: [3, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [2, 4] },
    { id: "a5", kind: "acceptor", label: "a5", at: [3, 4] },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. Each client selects a batcher at random, and here three clients select `b1`.",
      do: [
        { op: "msg", from: "c1", to: "b1", label: "x" },
        { op: "msg", from: "c2", to: "b1", label: "y" },
        { op: "msg", from: "c3", to: "b1", label: "z" },
        { op: "set", id: "b1", lines: ["x, y, z"] },
      ] },
    { say: "Batcher `b1` has sufficiently many commands. It sends one batch, so the leader receives one message and not three.",
      do: [
        { op: "msg", from: "b1", to: "p1", label: "[x,y,z]" },
        { op: "set", id: "b1", lines: ["empty"] },
        { op: "meter", id: "p1", value: 1 / 3, label: "got 1" },
      ] },
    { say: "The leader gives the batch log entry 0. It does not form batches any more.",
      do: [{ op: "set", id: "p1", lines: ["0:[x,y,z]"] }] },
    { say: "The leader sends one message to a proxy leader.",
      do: [{ op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, [x,y,z]⟩" }] },
    { say: "From here nothing is new. The proxy leader sends the batch to one full column.",
      do: [
        { op: "msg", from: "l2", to: ["a1", "a4"], label: "Phase2a⟨0, [x,y,z]⟩" },
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1" },
      ] },
    { say: "The column votes, so the batch is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, [x,y,z]⟩" },
        { op: "msg", from: "a4", to: "l2", label: "Phase2b⟨0, [x,y,z]⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "l2", state: "chosen" },
      ] },
    { say: "Each replica executes the batch. Replica `r2` must still send one result to each client: the next page changes this.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨0, [x,y,z]⟩" },
        { op: "set", id: "r1", lines: ["executed", "x,y,z"] },
        { op: "set", id: "r2", lines: ["executed", "x,y,z", "3 to send"] },
        { op: "set", id: "r3", lines: ["executed", "x,y,z"] },
        { op: "mark", id: "r2", state: "hot" },
      ] },
    { say: "A different case: only one command arrives at `b3`. The batch is not full, so `b3` waits.",
      do: [
        { op: "msg", from: "c4", to: "b3", label: "v" },
        { op: "mark", id: "r2", state: "idle" },
        { op: "set", id: "b3", lines: ["v", "timer on"] },
      ] },
    { say: "The timeout expires, so `b3` sends the small batch.",
      do: [
        { op: "msg", from: "b3", to: "p1", label: "[v]" },
        { op: "set", id: "b3", lines: ["empty"] },
        { op: "set", id: "p1", lines: ["0:[x,y,z]", "1: [v]"] },
        { op: "meter", id: "p1", value: 2 / 3, label: "got 2" },
      ] },
    { say: "If the load grows, add batchers. They do not talk to each other.",
      do: [{ op: "show", id: "b4" }, { op: "mark", id: "b4", state: "new" }] },
  ],
};
export default scene;
