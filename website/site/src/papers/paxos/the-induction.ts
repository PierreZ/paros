// Section 2.2 of the paper: the induction that proves P2b. Phase 1 is not
// drawn. It is legal here: 1 asks a1 a2 a3, 2 asks a3 a4 a5, 3 asks a1 a4 a5.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The value stays the same",
  marks: { voted: "accepted", quorum: "majority" },
  grid: [5, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "p3", kind: "proposer", label: "p3", at: [4, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 1] },
    { id: "a5", kind: "acceptor", label: "a5", at: [4, 1] },
  ],
  steps: [
    { say: "Here `m` is 1 and `v` is `X`: `p1` issues `(1, X)`.",
      do: [
        { op: "set", id: "p1", lines: ["(1, X)"] },
      ] },
    { say: "`a1`, `a2` and `a3` accept `(1, X)`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "(1, X)" },
        { op: "set", id: "a1", lines: ["(1, X)"] },
        { op: "set", id: "a2", lines: ["(1, X)"] },
        { op: "set", id: "a3", lines: ["(1, X)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "Proposal 1 is chosen. These three acceptors are the majority `C`.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
    { say: "`p2` has number 2. It looks at a majority `S`: `a3`, `a4` and `a5`.",
      do: [
        { op: "set", id: "p2", lines: ["n = 2"] },
        { op: "mark", id: "a3", state: "quorum" },
        { op: "mark", id: "a4", state: "quorum" },
        { op: "mark", id: "a5", state: "quorum" },
      ] },
    { say: "`S` and `C` have `a3` in common. The highest proposal below 2 in `S` is `(1, X)`, so the value must be `X`.",
      do: [
        { op: "mark", id: "a4", state: "idle" },
        { op: "mark", id: "a5", state: "idle" },
        { op: "set", id: "p2", lines: ["(2, X)"] },
      ] },
    { say: "`a4` and `a5` accept `(2, X)`. The message to `a3` is lost.",
      do: [
        { op: "msg", from: "p2", to: "a3", label: "(2, X)", lost: true },
        { op: "msg", from: "p2", to: ["a4", "a5"], label: "(2, X)" },
        { op: "set", id: "a4", lines: ["(2, X)"] },
        { op: "set", id: "a5", lines: ["(2, X)"] },
        { op: "mark", id: "a3", state: "chosen" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "a5", state: "voted" },
      ] },
    { say: "`p3` has number 3. It looks at another majority `S`: `a1`, `a4` and `a5`.",
      do: [
        { op: "set", id: "p3", lines: ["n = 3"] },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a4", state: "quorum" },
        { op: "mark", id: "a5", state: "quorum" },
      ] },
    { say: "Each proposal from 1 to 2 has value `X`. The highest one in `S` is `(2, X)`, so the value must be `X` again.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "set", id: "p3", lines: ["(3, X)"] },
      ] },
    { say: "Proposal `(3, X)` goes out. Each acceptor accepts it.",
      do: [
        { op: "msg", from: "p3", to: ["a1", "a2", "a3", "a4", "a5"], label: "(3, X)" },
        { op: "set", id: "a1", lines: ["(3, X)"] },
        { op: "set", id: "a2", lines: ["(3, X)"] },
        { op: "set", id: "a3", lines: ["(3, X)"] },
        { op: "set", id: "a4", lines: ["(3, X)"] },
        { op: "set", id: "a5", lines: ["(3, X)"] },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "a5", state: "voted" },
      ] },
    { say: "The same step works for number 4, 5 and all later numbers. The value is always `X`.",
      do: [
        { op: "mark", id: "a4", state: "chosen" },
        { op: "mark", id: "a5", state: "chosen" },
      ] },
  ],
};
export default scene;
