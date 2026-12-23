// Figure 2 of the paper: round 1 with the configuration C1, after round 0
// used C0 (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Round 1 moves from C0 to C1",
  grid: [3, 4],
  actors: [
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 0] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 0] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 0] },
    { id: "c", kind: "client", label: "c1", at: [0, 1] },
    { id: "p", kind: "proposer", label: "p1", at: [1, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 3], hidden: true },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 3], hidden: true },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "C0", title: "C0", members: ["a1", "a2", "a3"] },
    { id: "C1", title: "C1", members: ["b1", "b2", "b3"], hidden: true },
  ],
  steps: [
    { say: "Figure 2 of the paper. We add that no acceptor voted in round 0; now a client sends `x` to the proposer `p1`.",
      do: [
        { op: "set", id: "m1", lines: ["0: C0"] },
        { op: "set", id: "m2", lines: ["0: C0"] },
        { op: "set", id: "m3", lines: ["0: C0"] },
        { op: "msg", from: "c", to: "p", label: "x" },
      ] },
    { say: "The proposer starts round 1 and selects `C1`.",
      do: [
        { op: "set", id: "p", lines: ["round 1"] },
        { op: "show", id: ["C1", "b1", "b2", "b3"] },
        { op: "mark", id: "C1", state: "new" },
      ] },
    { say: "Matchmaking: it sends `C1` to the matchmakers, and each one writes `C1` in its log.",
      do: [
        { op: "msg", from: "p", to: ["m1", "m2", "m3"], label: "MatchA(1, C1)" },
        { op: "set", id: "m1", lines: ["0: C0", "1: C1"] },
        { op: "set", id: "m2", lines: ["0: C0", "1: C1"] },
        { op: "set", id: "m3", lines: ["0: C0", "1: C1"] },
      ] },
    { say: "The answers of `f+1 = 2` matchmakers are sufficient: round 0 used `C0`.",
      do: [
        { op: "msg", from: "m1", to: "p", label: "MatchB(1, {(0, C0)})" },
        { op: "msg", from: "m2", to: "p", label: "MatchB(1, {(0, C0)})" },
        { op: "set", id: "p", lines: ["round 1", "H1 = {C0}"] },
      ] },
    { say: "Phase 1 goes to the old configuration `C0`.",
      do: [
        { op: "msg", from: "p", to: ["a1", "a2", "a3"], label: "Phase1A(1)" },
        { op: "set", id: "a1", lines: ["r = 1"] },
        { op: "set", id: "a2", lines: ["r = 1"] },
        { op: "set", id: "a3", lines: ["r = 1"] },
      ] },
    { say: "A Phase 1 quorum of `C0` reports no vote.",
      do: [
        { op: "msg", from: "a1", to: "p", label: "Phase1B(1, -1, null)" },
        { op: "msg", from: "a2", to: "p", label: "Phase1B(1, -1, null)" },
        { op: "mark", id: "C0", state: "quorum" },
      ] },
    { say: "Phase 2 goes to the new configuration `C1`.",
      do: [
        { op: "msg", from: "p", to: ["b1", "b2", "b3"], label: "Phase2A(1, x)" },
        { op: "set", id: "b1", lines: ["x in 1"] },
        { op: "set", id: "b2", lines: ["x in 1"] },
        { op: "set", id: "b3", lines: ["x in 1"] },
        { op: "mark", id: "b1", state: "voted" },
        { op: "mark", id: "b2", state: "voted" },
        { op: "mark", id: "b3", state: "voted" },
      ] },
    { say: "A Phase 2 quorum of `C1` voted, so `x` is chosen.",
      do: [
        { op: "msg", from: "b1", to: "p", label: "Phase2B(1)" },
        { op: "msg", from: "b2", to: "p", label: "Phase2B(1)" },
        { op: "mark", id: "C1", state: "chosen" },
        { op: "set", id: "p", lines: ["round 1", "x chosen"] },
      ] },
    { say: "The proposer tells the client.",
      do: [
        { op: "msg", from: "p", to: "c", label: "x is chosen" },
        { op: "mark", id: "c", state: "chosen" },
      ] },
  ],
};
export default scene;
