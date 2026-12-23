// Section 3.5, the first paragraph: the example of the paper, step by step.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The matchmakers forget C0 too early",
  grid: [3, 3],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 0] },
    { id: "m", kind: "matchmaker", label: "all three", at: [1, 1] },
    { id: "C0", kind: "acceptor", label: "all of C0", at: [0, 2] },
    { id: "C1", kind: "acceptor", label: "all of C1", at: [1, 2] },
    { id: "C2", kind: "acceptor", label: "all of C2", at: [2, 2] },
  ],
  steps: [
    { say: "Our example: round 0 chose `x` in `C0`. Here one box shows all acceptors of a configuration.",
      do: [
        { op: "set", id: "C0", lines: ["x in 0"] },
        { op: "mark", id: "C0", state: "chosen" },
        { op: "set", id: "m", lines: ["w = 0", "0: C0"] },
        { op: "set", id: "C1", lines: ["no vote"] },
        { op: "set", id: "C2", lines: ["no vote"] },
      ] },
    { say: "The proposer `p1` starts round 1 with `C1`. The matchmakers report `C0`.",
      do: [
        { op: "msg", from: "p1", to: "m", label: "MatchA(1, C1)" },
        { op: "set", id: "p1", lines: ["round 1"] },
        { op: "set", id: "m", lines: ["w = 0", "0: C0", "1: C1"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p1", label: "MatchB(1, 0, {(0, C0)})" },
      { op: "set", id: "p1", lines: ["round 1", "H1 = {C0}"] },
    ] },
    { say: "Here is the error. `p1` did not run Phase 1, but it tells the matchmakers to forget the rounds below 1.",
      do: [
        { op: "msg", from: "p1", to: "m", label: "GarbageA(1)" },
        { op: "mark", id: "p1", state: "wrong" },
        { op: "set", id: "m", lines: ["w = 1", "1: C1"] },
      ] },
    { say: "The matchmakers obey, and `C0` stops. The only votes for `x` were there.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "GarbageB(1)" },
        { op: "mark", id: "C0", state: "retired" },
      ] },
    { say: "Then `p1` crashes. It did not learn `x`, and no acceptor of `C1` has a vote.",
      do: [{ op: "mark", id: "p1", state: "down" }] },
    { say: "The proposer `p2` starts round 2 with `C2`. The matchmakers report only `C1`.",
      do: [
        { op: "msg", from: "p2", to: "m", label: "MatchA(2, C2)" },
        { op: "set", id: "p2", lines: ["round 2"] },
        { op: "set", id: "m", lines: ["w = 1", "1: C1", "2: C2"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p2", label: "MatchB(2, 1, {(1, C1)})" },
      { op: "set", id: "p2", lines: ["round 2", "H2 = {C1}"] },
    ] },
    { say: "Phase 1 of round 2 asks `C1`.",
      do: [{ op: "msg", from: "p2", to: "C1", label: "Phase1A(2)" }] },
    { say: "No acceptor of `C1` has a vote, so `k = -1`.", do: [
      { op: "msg", from: "C1", to: "p2", label: "Phase1B(2, -1, null)" },
      { op: "set", id: "p2", lines: ["round 2", "k = -1"] },
    ] },
    { say: "So `p2` decides that it is free to propose `y`.",
      do: [
        { op: "msg", from: "p2", to: "C2", label: "Phase2A(2, y)" },
        { op: "set", id: "C2", lines: ["y in 2"] },
        { op: "mark", id: "C2", state: "voted" },
      ] },
    { say: "Round 0 chose `x` and round 2 chose `y`. Two values are chosen, and safety is lost.",
      do: [
        { op: "msg", from: "C2", to: "p2", label: "Phase2B(2)" },
        { op: "mark", id: "C2", state: "wrong" },
        { op: "set", id: "p2", lines: ["round 2", "y chosen"] },
        { op: "mark", id: "p2", state: "wrong" },
      ] },
  ],
};
export default scene;
