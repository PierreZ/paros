// Section 3.5, Scenario 2: Phase 1 of round 1 finds k = -1 (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Phase 1 finds no vote, then C0 can go",
  grid: [3, 3],
  actors: [
    { id: "m", kind: "matchmaker", label: "all three", at: [1, 0] },
    { id: "C1", kind: "acceptor", label: "all of C1", at: [2, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  groups: [{ id: "C0", title: "configuration C0", members: ["a1", "a2", "a3"] }],
  steps: [
    { say: "Our example: round 0 used `C0`, but no acceptor voted. The proposer `p1` did the matchmaking of round 1 with `C1`.",
      do: [
        { op: "set", id: "m", lines: ["w = 0", "0: C0", "1: C1"] },
        { op: "set", id: "p1", lines: ["round 1", "H1 = {C0}"] },
        { op: "set", id: "C1", lines: ["no vote"] },
      ] },
    { say: "Phase 1 of round 1 asks `C0`.",
      do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase1A(1)" },
        { op: "msg", from: "p1", to: "a3", label: "Phase1A(1)", lost: true },
        { op: "set", id: "a1", lines: ["round 1"] },
        { op: "set", id: "a2", lines: ["round 1"] },
      ] },
    { say: "A Phase 1 quorum reports no vote, so `k = -1`. These acceptors also refuse round 0 from now on.",
      do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase1B(1, -1, null)" },
        { op: "msg", from: "a2", to: "p1", label: "Phase1B(1, -1, null)" },
        { op: "mark", id: "C0", state: "quorum" },
        { op: "set", id: "p1", lines: ["round 1", "k = -1"] },
      ] },
    { say: "Round 0 chose nothing, and it never will. So `p1` can collect it now, before it proposes a value.",
      do: [
        { op: "msg", from: "p1", to: "m", label: "GarbageA(1)" },
        { op: "set", id: "m", lines: ["w = 1", "1: C1"] },
      ] },
    { say: "When `f+1` matchmakers confirm, the acceptors of `C0` can stop.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "GarbageB(1)" },
        { op: "mark", id: "C0", state: "retired" },
        { op: "mark", id: "a1", state: "retired" },
        { op: "mark", id: "a2", state: "retired" },
        { op: "mark", id: "a3", state: "retired" },
      ] },
    { say: "Then `p1` crashes. It proposed no value.",
      do: [{ op: "mark", id: "p1", state: "down" }] },
    { say: "The next proposer `p2` learns only of `C1`.",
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
    { say: "`p2` finds no vote in `C1`, so it is free to propose any value. This is correct, because nothing was lost.", do: [
      { op: "msg", from: "C1", to: "p2", label: "Phase1B(2, -1, null)" },
      { op: "set", id: "p2", lines: ["round 2", "k = -1"] },
    ] },
  ],
};
export default scene;
