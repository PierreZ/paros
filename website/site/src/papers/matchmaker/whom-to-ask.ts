// Our example (the paper has no figure for it): Phase 1 with the wrong
// configuration, then with the right one (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Round 1 asks the wrong acceptors, then the right ones",
  grid: [3, 3],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 0] },
    { id: "p", kind: "proposer", label: "p1", at: [1, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 2] },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 2] },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 2] },
  ],
  groups: [
    { id: "C0", title: "round 0: C0", members: ["a1", "a2", "a3"] },
    { id: "C1", title: "round 1: C1", members: ["b1", "b2", "b3"] },
  ],
  steps: [
    { say: "Our example, not a figure of the paper: round 0 used `C0`. Two of its three acceptors voted for `x`, so `x` is chosen.",
      do: [
        { op: "set", id: "a1", lines: ["x in 0"] },
        { op: "set", id: "a2", lines: ["x in 0"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "C0", state: "chosen" },
        { op: "set", id: "p", lines: ["round 1"] },
      ] },
    { say: "The wrong way: the proposer of round 1 asks only its new acceptors.",
      do: [
        { op: "msg", from: "p", to: ["b1", "b2"], label: "Phase1A(1)" },
      ] },
    { say: "They never voted, so they report nothing.",
      do: [
        { op: "msg", from: "b1", to: "p", label: "Phase1B(1, -1, null)" },
        { op: "msg", from: "b2", to: "p", label: "Phase1B(1, -1, null)" },
        { op: "set", id: "p", lines: ["round 1", "no vote"] },
      ] },
    { say: "The proposer finds no value, and it proposes its own value `y`.",
      do: [
        { op: "msg", from: "p", to: ["b1", "b2"], label: "Phase2A(1, y)" },
        { op: "set", id: "b1", lines: ["y in 1"] },
        { op: "set", id: "b2", lines: ["y in 1"] },
        { op: "mark", id: "b1", state: "voted" },
        { op: "mark", id: "b2", state: "voted" },
      ] },
    { say: "Now `C0` chose `x` and `C1` chose `y`. The two sets share no acceptor, so nobody saw the error.",
      do: [
        { op: "msg", from: "b1", to: "p", label: "Phase2B(1)" },
        { op: "msg", from: "b2", to: "p", label: "Phase2B(1)" },
        { op: "mark", id: "C1", state: "wrong" },
        { op: "mark", id: "p", state: "wrong" },
        { op: "set", id: "p", lines: ["two values:", "x and y"] },
      ] },
    { say: "Now go back to the start of round 1. The right way: ask `C0`.",
      do: [
        { op: "set", id: "b1", lines: [] },
        { op: "set", id: "b2", lines: [] },
        { op: "mark", id: "b1", state: "idle" },
        { op: "mark", id: "b2", state: "idle" },
        { op: "mark", id: "C1", state: "idle" },
        { op: "mark", id: "p", state: "idle" },
        { op: "set", id: "p", lines: ["round 1"] },
      ] },
    { do: [
        { op: "msg", from: "p", to: ["a1", "a2", "a3"], label: "Phase1A(1)" },
        { op: "set", id: "a1", lines: ["r = 1", "x in 0"] },
        { op: "set", id: "a2", lines: ["r = 1", "x in 0"] },
        { op: "set", id: "a3", lines: ["r = 1"] },
      ] },
    { say: "Each acceptor that answers ignores round 0 from now on. Here `a3` has no vote.",
      do: [
        { op: "msg", from: "a3", to: "p", label: "Phase1B(1, -1, null)" },
      ] },
    { say: "With `a2`, a Phase 1 quorum of `C0` answered. It reports `x`.",
      do: [
        { op: "msg", from: "a2", to: "p", label: "Phase1B(1, 0, x)" },
        { op: "set", id: "p", lines: ["round 1", "must use x"] },
      ] },
    { say: "Phase 2 goes to `C1`, with `x`.",
      do: [
        { op: "msg", from: "p", to: ["b1", "b2", "b3"], label: "Phase2A(1, x)" },
        { op: "set", id: "b1", lines: ["x in 1"] },
        { op: "set", id: "b2", lines: ["x in 1"] },
        { op: "set", id: "b3", lines: ["x in 1"] },
        { op: "mark", id: "b1", state: "voted" },
        { op: "mark", id: "b2", state: "voted" },
        { op: "mark", id: "b3", state: "voted" },
      ] },
    { do: [
        { op: "msg", from: "b1", to: "p", label: "Phase2B(1)" },
        { op: "msg", from: "b2", to: "p", label: "Phase2B(1)" },
        { op: "mark", id: "C1", state: "chosen" },
        { op: "set", id: "p", lines: ["round 1", "x chosen"] },
      ] },
  ],
};
export default scene;
