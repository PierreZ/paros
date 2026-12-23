// The read path of sections 4.1 and 4.2 (f = 1). The paper has no figure for
// it: the watermarks and the replica that is late are our example. The leader
// and the proxy leaders have no part, so they are not drawn.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One batch of three reads",
  grid: [4, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "b1", kind: "batcher", label: "b1", at: [0, 1] },
    { id: "b2", kind: "batcher", label: "b2", at: [1, 1] },
    { id: "d1", kind: "unbatcher", label: "d1", at: [2, 1] },
    { id: "d2", kind: "unbatcher", label: "d2", at: [3, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [0, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [1, 3] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [3, 2] },
  ],
  groups: [{ id: "row1", title: "row 1", members: ["a1", "a2"], hidden: true }],
  steps: [
    { say: "Each acceptor keeps its vote watermark `w`. Replica `r2` is late: it executed the log only up to entry 4.",
      do: [
        { op: "set", id: "a1", lines: ["w = 4"] },
        { op: "set", id: "a2", lines: ["w = 5"] },
        { op: "set", id: "a3", lines: ["w = 4"] },
        { op: "set", id: "a4", lines: ["w = 5"] },
        { op: "set", id: "r1", lines: ["did 0–5"] },
        { op: "set", id: "r2", lines: ["did 0–4"] },
      ] },
    { say: "Three clients each send a read to batcher `b2`.",
      do: [
        { op: "msg", from: "c1", to: "b2", label: "read x" },
        { op: "msg", from: "c2", to: "b2", label: "read y" },
        { op: "msg", from: "c3", to: "b2", label: "read z" },
        { op: "set", id: "b2", lines: ["x, y, z"] },
      ] },
    { say: "The batcher makes one read batch `X`. Only now does it ask the acceptors.",
      do: [
        { op: "set", id: "b2", lines: ["X =", "[x,y,z]"] },
        { op: "show", id: "row1" },
      ] },
    { say: "It sends `PreRead⟨⟩` to one full row, one time for the full batch.",
      do: [
        { op: "msg", from: "b2", to: ["a1", "a2"], label: "PreRead⟨⟩" },
      ] },
    { say: "Each acceptor of the row answers with its vote watermark. The batcher takes the maximum, 5.",
      do: [
        { op: "msg", from: "a1", to: "b2", label: "PreReadAck⟨4⟩" },
        { op: "msg", from: "a2", to: "b2", label: "PreReadAck⟨5⟩" },
        { op: "mark", id: "row1", state: "quorum" },
        { op: "set", id: "b2", lines: ["X =", "[x,y,z]", "i = 5"] },
      ] },
    { say: "It sends the full batch to one replica.",
      do: [
        { op: "msg", from: "b2", to: "r2", label: "Read⟨X, 5⟩" },
        { op: "set", id: "r2", lines: ["did 0–4", "X waits"] },
      ] },
    { say: "Replica `r2` executed only up to entry 4, so the reads wait. Then it executes entry 5, and after it all reads of `X`.",
      do: [{ op: "set", id: "r2", lines: ["did 0–5", "x',y',z'"] }] },
    { say: "It sends one result batch to an unbatcher.",
      do: [
        { op: "msg", from: "r2", to: "d1", label: "[x', y', z']" },
        { op: "set", id: "d1", lines: ["x',y',z'"] },
      ] },
    { say: "The unbatcher sends each result to its client. The leader did no work, so it is not in this drawing.",
      do: [
        { op: "msg", from: "d1", to: "c1", label: "x'" },
        { op: "msg", from: "d1", to: "c2", label: "y'" },
        { op: "msg", from: "d1", to: "c3", label: "z'" },
        { op: "set", id: "d1", lines: ["sent 3"] },
      ] },
  ],
};
export default scene;
