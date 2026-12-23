// Figure 19 of the paper (f = 1). The steps before the choice of the batch
// are in batchers. Only the proxy leader of this batch is drawn. The second batch (r1, d1) is our example, and
// its steps before the results are not drawn. The meters count the messages
// sent for one batch of three commands.
import type { Op, Scene } from "../../papers";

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
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. As on the page before, column 1 voted for a batch of three commands, so entry 0 is chosen.",
      do: [
        { op: "set", id: "p1", lines: ["0:[x,y,z]"] },
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "l2", state: "chosen" },
      ] },
    { say: "The proxy leader tells every replica. Each replica executes the batch.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨0, [x,y,z]⟩" },
        { op: "set", id: "r1", lines: ["executed", "x,y,z"] },
        { op: "set", id: "r2", lines: ["executed", "x,y,z"] },
        { op: "set", id: "r3", lines: ["executed", "x,y,z"] },
      ] },
    { say: "Replica `r2` answers this batch. It puts the three results `x'`, `y'` and `z'` into one result batch.",
      do: [{ op: "set", id: "r2", lines: ["results:", "x',y',z'"] }] },
    { say: "Replica `r2` sends one message to an unbatcher that it selects at random.",
      do: [
        { op: "msg", from: "r2", to: "d2", label: "[x', y', z']" },
        { op: "set", id: "r2", lines: ["executed", "x,y,z"] },
        { op: "meter", id: "r2", value: 1 / 3, label: "sent 1" },
        { op: "set", id: "d2", lines: ["x',y',z'"] },
      ] },
    { say: "The unbatcher opens the batch and sends each result to its client.",
      do: [
        { op: "msg", from: "d2", to: "c1", label: "x'" },
        { op: "msg", from: "d2", to: "c2", label: "y'" },
        { op: "msg", from: "d2", to: "c3", label: "z'" },
        { op: "set", id: "d2", lines: [] },
        { op: "meter", id: "d2", value: 1, label: "sent 3" },
      ] },
    { say: "The next batch is in entry 1 (its votes are not drawn). Each replica executes it, and `r1` answers it.",
      do: ["r1", "r2", "r3"].map((id): Op => ({ op: "set", id, lines: ["executed", "entry 1"] })) },
    { say: "Replica `r1` selects a different unbatcher at random. No unbatcher needs to know the others.",
      do: [
        { op: "msg", from: "r1", to: "d1", label: "results" },
        { op: "meter", id: "r1", value: 1 / 3, label: "sent 1" },
        { op: "set", id: "d1", lines: ["results"] },
      ] },
    { say: "This unbatcher also sends each result to its client.",
      do: [
        { op: "msg", from: "d1", to: ["c1", "c2", "c3"], label: "result" },
        { op: "set", id: "d1", lines: [] },
        { op: "meter", id: "d1", value: 1, label: "sent 3" },
      ] },
    { say: "If the load grows, add unbatchers.",
      do: [{ op: "show", id: "d3" }, { op: "mark", id: "d3", state: "new" }] },
  ],
};
export default scene;
