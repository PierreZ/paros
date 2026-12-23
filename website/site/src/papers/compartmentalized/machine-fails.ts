// What the paper says, and does not say, when one machine of each role fails
// (f = 1, so f + 1 = 2 machines of each role). The paper has no figure for
// it: the situations are our examples. Each example repairs the machine of the
// one before, because only one machine can be down at a time.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One machine of each role fails",
  grid: [4, 5],
  actors: [
    { id: "b1", kind: "batcher", label: "b1", at: [0, 0] },
    { id: "b2", kind: "batcher", label: "b2", at: [1, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 1] },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [2, 1] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [3, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a4", kind: "acceptor", label: "a4", at: [0, 3] },
    { id: "a5", kind: "acceptor", label: "a5", at: [1, 3] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 3] },
    { id: "r2", kind: "replica", label: "r2", at: [3, 3] },
    { id: "c1", kind: "client", label: "c1", at: [0, 4] },
    { id: "d1", kind: "unbatcher", label: "d1", at: [2, 4] },
    { id: "d2", kind: "unbatcher", label: "d2", at: [3, 4] },
  ],
  steps: [
    { say: "A smaller grid: 2 rows, 2 columns. Here `f = 1`: each role has at least two machines, and one machine can fail.",
      do: [
        { op: "set", id: "p1", lines: ["leader"] },
        { op: "set", id: "b1", lines: ["x, y"] },
      ] },
    { say: "Batcher `b1` fails with two commands that it did not send. The paper says that these commands are lost (section 9).",
      do: [
        { op: "mark", id: "b1", state: "down" },
        { op: "set", id: "b1", lines: ["x, y lost"] },
      ] },
    { say: "Each example starts with all machines good. In this one, the leader `p1` fails.",
      do: [
        { op: "mark", id: "b1", state: "idle" },
        { op: "set", id: "b1", lines: [] },
        { op: "mark", id: "p1", state: "down" },
      ] },
    { say: "Proposer `p2` must lead, but the paper does not say how it learns that. A new leader runs Phase 1 on one full row, and any row is good (section 3.2).",
      do: [
        { op: "msg", from: "p2", to: ["a1", "a2"], label: "Phase1a" },
        { op: "lit", set: "row", ids: ["a1", "a2"], title: "row 1" },
      ] },
    { say: "Each acceptor of the row answers. Now `p2` is the leader.",
      do: [
        { op: "msg", from: "a1", to: "p2", label: "Phase1b" },
        { op: "msg", from: "a2", to: "p2", label: "Phase1b" },
        { op: "set", id: "p1", lines: [] },
        { op: "set", id: "p2", lines: ["leader"] },
      ] },
    { say: "All machines are good again. The leader sends the command of log entry 7 to proxy leader `l2`.",
      do: [
        { op: "mark", id: "p1", state: "idle" },
        { op: "lit", set: "row", ids: null },
        { op: "msg", from: "p2", to: "l2", label: "Phase2a⟨7, x⟩" },
        { op: "set", id: "l2", lines: ["7: x"] },
      ] },
    { say: "Proxy leader `l2` fails while it holds this command.",
      do: [
        { op: "mark", id: "l2", state: "down" },
      ] },
    { say: "The other proxy leader can take new commands: there are at least `f + 1` (section 3.1).",
      do: [
        { op: "msg", from: "p2", to: "l1", label: "Phase2a⟨8, y⟩" },
        { op: "set", id: "l1", lines: ["8: y"] },
      ] },
    { say: "Column 1 votes for entry 8 (not drawn), so it is chosen. Entry 7 is a hole, so no replica can execute entry 8.",
      do: [
        { op: "msg", from: "l1", to: ["r1", "r2"], label: "chosen⟨8, y⟩" },
        { op: "slots", id: "r1", cells: [{ label: "7", state: "hole" }, { label: "8", state: "chosen" }] },
        { op: "slots", id: "r2", cells: [{ label: "7", state: "hole" }, { label: "8", state: "chosen" }] },
      ] },
    { say: "The paper does not say who sends the command of entry 7 again." },
    { say: "All machines are good again, and the log has no hole. Then acceptor `a5` fails.",
      do: [
        { op: "mark", id: "l2", state: "idle" },
        { op: "set", id: "l2", lines: [] },
        { op: "set", id: "l1", lines: [] },
        { op: "slots", id: "r1", cells: [{ label: "7", state: "executed" }, { label: "8", state: "executed" }] },
        { op: "slots", id: "r2", cells: [{ label: "7", state: "executed" }, { label: "8", state: "executed" }] },
        { op: "mark", id: "a5", state: "down" },
      ] },
    { say: "Proxy leader `l1` sends a write to column 2. A write needs every acceptor of the column, so it cannot be chosen there.",
      do: [
        { op: "set", id: "l1", lines: ["9: z"] },
        { op: "msg", from: "l1", to: "a2", label: "Phase2a⟨9, z⟩" },
        { op: "msg", from: "l1", to: "a5", label: "Phase2a⟨9, z⟩", lost: true },
        { op: "lit", set: "column", ids: ["a2", "a5"], title: "column 2, not full" },
      ] },
    { say: "Client `c1` asks row 2. A read needs every acceptor of the row, so it cannot finish there.",
      do: [
        { op: "msg", from: "c1", to: "a4", label: "PreRead⟨⟩" },
        { op: "msg", from: "c1", to: "a5", label: "PreRead⟨⟩", lost: true },
        { op: "lit", set: "row", ids: ["a4", "a5"], title: "row 2, not full" },
      ] },
    { say: "Column 1 and row 1 are full, and any row and any column is good (section 3.2). The paper does not say how the proxy leader or the client changes to them.",
      do: [
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1, full" },
        { op: "lit", set: "row", ids: ["a1", "a2"], title: "row 1, full" },
      ] },
    { say: "All machines are good again. Then replica `r2` fails before it sends the results of one batch, and the paper does not say who sends them now.",
      do: [
        { op: "mark", id: "a5", state: "idle" },
        { op: "lit", set: "column", ids: null },
        { op: "lit", set: "row", ids: null },
        { op: "set", id: "l1", lines: [] },
        { op: "mark", id: "r2", state: "down" },
        { op: "set", id: "r2", lines: ["results", "not sent"] },
      ] },
    { say: "The other replica executes the same log. The paper says that any replica can serve a read (section 3.4), so `c1` sends its read to `r1`.",
      do: [
        { op: "msg", from: "c1", to: "r1", label: "Read⟨x, i⟩" },
      ] },
    { say: "All machines are good again. Replica `r1` sends a result batch to unbatcher `d2`.",
      do: [
        { op: "mark", id: "r2", state: "idle" },
        { op: "set", id: "r2", lines: [] },
        { op: "msg", from: "r1", to: "d2", label: "results" },
        { op: "set", id: "d2", lines: ["results"] },
      ] },
    { say: "Unbatcher `d2` fails before it sends the results. The paper is silent on this batch.",
      do: [
        { op: "mark", id: "d2", state: "down" },
        { op: "set", id: "d2", lines: ["results", "not sent"] },
      ] },
    { say: "For the next batch, the replica can select the other unbatcher.",
      do: [
        { op: "msg", from: "r1", to: "d1", label: "next results" },
      ] },
    { say: "The paper says that new machines can replace failed ones, with a reconfiguration protocol (section 3.1). It cites two papers for it and describes no protocol.",
      do: [
        { op: "mark", id: "d2", state: "new" },
        { op: "set", id: "d2", lines: ["replaced"] },
      ] },
  ],
};
export default scene;
