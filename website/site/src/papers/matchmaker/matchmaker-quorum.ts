// The example of section 3.2 (f = 1, round 2). The failure of m3 is our
// addition.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Round 2 with one failed matchmaker",
  grid: [3, 2],
  actors: [
    { id: "p", kind: "proposer", label: "p1", at: [1, 0] },
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 1] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 1] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 1] },
  ],
  steps: [
    { say: "The example of section 3.2, `f = 1`. We add `m3` and its failure, and some lost `MatchA` messages, so the logs are not equal.",
      do: [
        { op: "set", id: "m1", lines: ["0: C0"] },
        { op: "set", id: "m2", lines: ["1: C1"] },
        { op: "set", id: "m3", lines: ["0: C0", "1: C1"] },
        { op: "set", id: "p", lines: ["round 2"] },
      ] },
    { say: "Then `m3` fails, the only one with the two configurations.",
      do: [
        { op: "mark", id: "m3", state: "down" },
      ] },
    { say: "The proposer starts round 2 and sends `C2` to all matchmakers.",
      do: [
        { op: "msg", from: "p", to: ["m1", "m2"], label: "MatchA(2, C2)" },
        { op: "msg", from: "p", to: "m3", label: "MatchA(2, C2)", lost: true },
        { op: "set", id: "m1", lines: ["0: C0", "2: C2"] },
        { op: "set", id: "m2", lines: ["1: C1", "2: C2"] },
      ] },
    { say: "The matchmaker `m1` knows only `C0`. One answer is not sufficient, so the proposer waits.",
      do: [
        { op: "msg", from: "m1", to: "p", label: "MatchB(2, {(0, C0)})" },
        { op: "lit", set: "r2", ids: ["m1"], title: "answered round 2" },
        { op: "set", id: "p", lines: ["round 2", "{C0}", "1 of 2"] },
      ] },
    { say: "The matchmaker `m2` knows only `C1`.",
      do: [
        { op: "msg", from: "m2", to: "p", label: "MatchB(2, {(1, C1)})" },
        { op: "lit", set: "r2", ids: ["m1", "m2"] },
        { op: "set", id: "p", lines: ["round 2", "{C0, C1}", "2 of 2"] },
      ] },
    { say: "Two answers are `f+1`. Their union `H2` has the two old configurations, and `m3` was not necessary.",
      do: [
        { op: "set", id: "p", lines: ["round 2", "H2 =", "{C0, C1}"] },
      ] },
    { say: "Is `C1` always in the union? Round 1 also needed `f+1` answers, here from `m2` and `m3`, and two such sets share a matchmaker.",
      do: [{ op: "lit", set: "r1", ids: ["m2", "m3"], title: "answered round 1" }] },
  ],
};
export default scene;
