// Section 2.2 of the paper: the two cases of P2c. Phase 1 is not drawn. It is
// legal here: each majority S is the set that a Phase 1 would ask.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Case (a), then case (b)",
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
    { say: "`p1` has number 1 and looks at `a1`, `a2` and `a3`. None of them accepted a proposal, so this is case (a).",
      do: [
        { op: "set", id: "p1", lines: ["n = 1", "free"] },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
      ] },
    { say: "`p1` can use any value, and it selects `X`.",
      do: [
        { op: "set", id: "p1", lines: ["(1, X)"] },
      ] },
    { say: "Only `a1` receives the proposal.",
      do: [
        { op: "msg", from: "p1", to: "a1", label: "(1, X)" },
        { op: "msg", from: "p1", to: ["a2", "a3"], label: "(1, X)", lost: true },
        { op: "set", id: "a1", lines: ["(1, X)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "mark", id: "a3", state: "idle" },
      ] },
    { say: "`p2` has number 2 and looks at `a2`, `a3` and `a4`. They accepted nothing, so this is case (a) again.",
      do: [
        { op: "set", id: "p2", lines: ["n = 2", "free"] },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
        { op: "mark", id: "a4", state: "quorum" },
      ] },
    { say: "`p2` can use any value, and it selects `Y`.",
      do: [
        { op: "set", id: "p2", lines: ["(2, Y)"] },
      ] },
    { say: "Only `a2` receives the proposal.",
      do: [
        { op: "msg", from: "p2", to: "a2", label: "(2, Y)" },
        { op: "msg", from: "p2", to: ["a3", "a4"], label: "(2, Y)", lost: true },
        { op: "set", id: "a2", lines: ["(2, Y)"] },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "idle" },
        { op: "mark", id: "a4", state: "idle" },
      ] },
    { say: "`p3` has number 3 and looks at `a1`, `a2` and `a3`. Two of them accepted a proposal, so this is case (b).",
      do: [
        { op: "set", id: "p3", lines: ["n = 3", "wants Z"] },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
      ] },
    { say: "The highest number below 3 is 2, at `a2`, and its value is `Y`. `p3` must use `Y`, not `X` and not `Z`.",
      do: [
        { op: "set", id: "p3", lines: ["(3, Y)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "idle" },
      ] },
    { say: "`a1`, `a2` and `a3` accept `(3, Y)`.",
      do: [
        { op: "msg", from: "p3", to: ["a1", "a2", "a3"], label: "(3, Y)" },
        { op: "set", id: "a1", lines: ["(3, Y)"] },
        { op: "set", id: "a2", lines: ["(3, Y)"] },
        { op: "set", id: "a3", lines: ["(3, Y)"] },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
      ] },
    { say: "`Y` is chosen. `X` was never chosen, because only `a1` accepted it.",
      do: [
        { op: "mark", id: "a1", state: "chosen" },
        { op: "mark", id: "a2", state: "chosen" },
        { op: "mark", id: "a3", state: "chosen" },
      ] },
  ],
};
export default scene;
