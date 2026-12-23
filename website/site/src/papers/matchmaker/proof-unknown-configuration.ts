// Case 1 of section 3.3, when H5 does not contain C3 (f = 1). The numbers are
// our example.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Round 5 never hears of round 3",
  grid: [3, 3],
  actors: [
    { id: "p3", kind: "proposer", label: "p3", at: [1, 0] },
    { id: "b", kind: "acceptor", label: "C3", at: [2, 0] },
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 1] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 1] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 1] },
    { id: "p5", kind: "proposer", label: "p5", at: [1, 2] },
  ],
  steps: [
    { say: "Our example, `f = 1`: the proposer of round 3 sends `C3` to the matchmakers. Only `m1` receives the message.",
      do: [
        { op: "set", id: "p3", lines: ["round 3"] },
        { op: "set", id: "b", lines: ["no message"] },
        { op: "msg", from: "p3", to: "m1", label: "MatchA(3, C3)" },
        { op: "msg", from: "p3", to: ["m2", "m3"], label: "MatchA(3, C3)", lost: true },
        { op: "set", id: "m1", lines: ["3: C3"] },
      ] },
    { say: "It has one answer, and it needs `f+1 = 2`. Before that it cannot start Phase 1 or Phase 2.",
      do: [
        { op: "msg", from: "m1", to: "p3", label: "MatchB(3, {})" },
        { op: "set", id: "p3", lines: ["round 3", "1 of 2"] },
      ] },
    { say: "The proposer of round 5 sends `C5`. The messages reach `m2` and `m3`.",
      do: [
        { op: "set", id: "p5", lines: ["round 5"] },
        { op: "msg", from: "p5", to: ["m2", "m3"], label: "MatchA(5, C5)" },
        { op: "msg", from: "p5", to: "m1", label: "MatchA(5, C5)", lost: true },
        { op: "set", id: "m2", lines: ["5: C5"] },
        { op: "set", id: "m3", lines: ["5: C5"] },
      ] },
    { say: "Two answers are sufficient, and neither names round 3.",
      do: [
        { op: "msg", from: "m2", to: "p5", label: "MatchB(5, {})" },
        { op: "msg", from: "m3", to: "p5", label: "MatchB(5, {})" },
        { op: "lit", set: "r5", ids: ["m2", "m3"], title: "f+1 answers for round 5" },
        { op: "set", id: "p5", lines: ["round 5", "H5 = {}"] },
      ] },
    { say: "Is that dangerous? The proposer of round 3 sends its request again.",
      do: [
        { op: "msg", from: "p3", to: ["m2", "m3"], label: "MatchA(3, C3)" },
      ] },
    { say: "The two logs have a higher round, so `m2` and `m3` ignore round 3.",
      do: [
        { op: "set", id: "m2", lines: ["5: C5", "ignores 3"] },
        { op: "set", id: "m3", lines: ["5: C5", "ignores 3"] },
      ] },
    { say: "Round 3 never gets a second answer. It never sends a value to `C3`, so it never chooses one.",
      do: [
        { op: "set", id: "p3", lines: ["round 3", "blocked"] },
        { op: "lit", set: "r3", ids: ["m1", "m2"], title: "f+1 answers that round 3 needs" },
      ] },
  ],
};
export default scene;
