// Section 3.5, Scenario 1: a value is chosen in round 1 (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Round 1 chooses x, then C0 can go",
  grid: [3, 3],
  actors: [
    { id: "C0", kind: "acceptor", label: "all of C0", at: [0, 0] },
    { id: "m", kind: "matchmaker", label: "all three", at: [1, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 2] },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 2] },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 2] },
  ],
  groups: [{ id: "C1", title: "configuration C1", members: ["b1", "b2", "b3"] }],
  steps: [
    { say: "Our example: an acceptor of `C0` voted for `x` in round 0. Phase 1 of round 1 found this vote, so `p1` must propose `x`.",
      do: [
        { op: "set", id: "C0", lines: ["one vote:", "x in 0"] },
        { op: "set", id: "m", lines: ["w = 0", "0: C0", "1: C1"] },
        { op: "set", id: "p1", lines: ["round 1", "k = 0"] },
      ] },
    { say: "`p1` sends `x` to the acceptors of `C1`. The message to `b3` is lost.",
      do: [
        { op: "msg", from: "p1", to: ["b1", "b2"], label: "Phase2A(1, x)" },
        { op: "msg", from: "p1", to: "b3", label: "Phase2A(1, x)", lost: true },
        { op: "set", id: "b1", lines: ["x in 1"] },
        { op: "set", id: "b2", lines: ["x in 1"] },
        { op: "mark", id: "b1", state: "voted" },
        { op: "mark", id: "b2", state: "voted" },
      ] },
    { say: "Two of three acceptors voted. The value `x` is chosen in round 1.",
      do: [
        { op: "msg", from: "b1", to: "p1", label: "Phase2B(1)" },
        { op: "msg", from: "b2", to: "p1", label: "Phase2B(1)" },
        { op: "lit", set: "v", ids: ["b1", "b2"], title: "Phase 2 quorum of round 1" },
        { op: "set", id: "p1", lines: ["round 1", "x chosen"] },
      ] },
    { say: "From this moment, `p1` can collect the rounds below 1.",
      do: [
        { op: "msg", from: "p1", to: "m", label: "GarbageA(1)" },
        { op: "set", id: "m", lines: ["w = 1", "1: C1"] },
      ] },
    { say: "When `f+1` matchmakers confirm, the acceptors of `C0` can stop.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "GarbageB(1)" },
        { op: "mark", id: "C0", state: "retired" },
      ] },
    { say: "Later, `p2` starts round 2. It learns only of `C1`.",
      do: [
        { op: "msg", from: "p2", to: "m", label: "MatchA(2, C2)" },
        { op: "set", id: "p2", lines: ["round 2"] },
        { op: "set", id: "m", lines: ["w = 1", "1: C1", "2: C2"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p2", label: "MatchB(2, 1, {(1, C1)})" },
      { op: "set", id: "p2", lines: ["round 2", "H2 = {C1}"] },
    ] },
    { say: "Phase 1 asks all of `C1`, and the message to `b1` is lost. The acceptor `b3` never voted.",
      do: [
        { op: "msg", from: "p2", to: ["b2", "b3"], label: "Phase1A(2)" },
        { op: "msg", from: "p2", to: "b1", label: "Phase1A(2)", lost: true },
        { op: "lit", set: "q", ids: ["b2", "b3"], title: "Phase 1 quorum of round 2" },
      ] },
    { do: [{ op: "msg", from: "b3", to: "p2", label: "Phase1B(2, -1, null)" }] },
    { say: "But `b2` is in both quorums, and it reports `x`. So `p2` finds `x` without `C0`.",
      do: [
        { op: "msg", from: "b2", to: "p2", label: "Phase1B(2, 1, x)" },
        { op: "set", id: "p2", lines: ["round 2", "k = 1", "propose x"] },
      ] },
  ],
};
export default scene;
