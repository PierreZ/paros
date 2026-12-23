// Figure 3 of the paper. The owners of the rounds are our choice: p1 owns
// rounds 0 and 3, p2 round 1, p3 round 2.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The log of one matchmaker",
  grid: [3, 2],
  actors: [
    { id: "p1", kind: "proposer", label: "p1", at: [0, 0] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 0] },
    { id: "p3", kind: "proposer", label: "p3", at: [2, 0] },
    { id: "m", kind: "matchmaker", label: "m1", at: [1, 1] },
  ],
  steps: [
    { say: "Figure 3 of the paper; the owners of the rounds are our choice. The log of this matchmaker has one entry for each round, and at the start it is empty.",
      do: [
        { op: "set", id: "m", lines: ["3: –", "2: –", "1: –", "0: –"] },
      ] },
    { say: "The proposer `p1` starts round 0 with `C0`. The matchmaker stores `C0` in entry 0.",
      do: [
        { op: "set", id: "p1", lines: ["round 0"] },
        { op: "msg", from: "p1", to: "m", label: "MatchA(0, C0)" },
        { op: "set", id: "m", lines: ["3: –", "2: –", "1: –", "0: C0"] },
      ] },
    { say: "No round is lower, so the answer has no configuration.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "MatchB(0, {})" },
      ] },
    { say: "Then `p3` starts round 2 with `C2`.",
      do: [
        { op: "set", id: "p3", lines: ["round 2"] },
        { op: "msg", from: "p3", to: "m", label: "MatchA(2, C2)" },
        { op: "set", id: "m", lines: ["3: –", "2: C2", "1: –", "0: C0"] },
      ] },
    { say: "The answer names round 0. Entry 1 stays empty.",
      do: [
        { op: "msg", from: "m", to: "p3", label: "MatchB(2, {(0, C0)})" },
      ] },
    { say: "Next, `p1` starts round 3 with `C3`.",
      do: [
        { op: "set", id: "p1", lines: ["round 3"] },
        { op: "msg", from: "p1", to: "m", label: "MatchA(3, C3)" },
        { op: "set", id: "m", lines: ["3: C3", "2: C2", "1: –", "0: C0"] },
      ] },
    { say: "The answer names the rounds 0 and 2. Now `p1` uses this list for its Phase 1.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "MatchB(3, {(0, C0), (2, C2)})" },
      ] },
    { say: "A late request for round 1 arrives.",
      do: [
        { op: "set", id: "p2", lines: ["round 1"] },
        { op: "msg", from: "p2", to: "m", label: "MatchA(1, C1)" },
      ] },
    { say: "The log has a higher round, so the matchmaker ignores the request. The list that `p1` received stays correct.",
      do: [
        { op: "set", id: "p2", lines: ["round 1", "no answer"] },
      ] },
  ],
};
export default scene;
