// Appendix A, Case 1, second half (an empty row keeps the labels clear of
// the title of C4): a matchmaker of Mi garbage collected round
// j. Example: j = 2, i' = 4, i = 6, f = 1.
import type { Op, Scene } from "../../papers";

const acceptors = (lines: string[][]): Op[] => ["b1", "b2", "b3"].map((id, k) => ({ op: "set", id, lines: lines[k] }));
/** `b2` and `b3` voted, or not. */
const votes = (state: "idle" | "voted"): Op[] => [{ op: "mark", id: "b2", state }, { op: "mark", id: "b3", state }];
/** The Phase 2 quorum that voted or knows, and the Phase 1 quorum of round 6. */
const phase2: Op = { op: "lit", set: "v", ids: ["b2", "b3"], title: "Phase 2 quorum of round 4" };
const phase1: Op = { op: "lit", set: "q", ids: ["b1", "b2"], title: "Phase 1 quorum of round 6" };
const off: Op[] = [{ op: "lit", set: "v", ids: null }, { op: "lit", set: "q", ids: null }];

const scene: Scene = {
  title: "Round 2 is forgotten: is it closed?",
  grid: [3, 4],
  actors: [
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 0] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 0] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 0] },
    { id: "p", kind: "proposer", label: "round 6", at: [1, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 3] },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 3] },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 3] },
  ],
  groups: [
    { id: "C4", title: "C4 of round i' = 4", members: ["b1", "b2", "b3"] },
  ],
  steps: [
    { say: "Our example: round 4 sent `GarbageA(4)` to the matchmakers. So `m1` and `m2` forgot round 2, and round 4 is the round `i'`.",
      do: [{ op: "set", id: "m1", lines: ["w = 4", "4: C4"] }, { op: "set", id: "m2", lines: ["w = 4", "4: C4"] }, { op: "set", id: "m3", lines: ["w = 0", "2: C2", "4: C4"] }] },
    { say: "Round 6 runs matchmaking. The answers of `Mi = {m1, m2}` give `C4` and say nothing about round `j = 2`.",
      do: [{ op: "msg", from: "p", to: ["m1", "m2", "m3"], label: "MatchA(6, C6)" }, { op: "set", id: "m1", lines: ["w = 4", "4: C4", "6: C6"] }, { op: "set", id: "m2", lines: ["w = 4", "4: C4", "6: C6"] }, { op: "set", id: "m3", lines: ["w = 0", "2: C2", "4: C4", "6: C6"] }] },
    { do: [{ op: "msg", from: "m1", to: "p", label: "MatchB(6, 4, {(4, C4)})" }, { op: "msg", from: "m2", to: "p", label: "MatchB(6, 4, {(4, C4)})" }, { op: "lit", set: "mi", ids: ["m1", "m2"], title: "Mi, the f+1 that answered" }, { op: "set", id: "p", lines: ["H6 = {C4}"] }] },
    { say: "Scenario 1: round 4 chose a value, with the votes of `b2` and `b3`.",
      do: [{ op: "lit", set: "mi", ids: null }, ...acceptors([["no vote"], ["x in 4"], ["x in 4"]]), ...votes("voted"), phase2] },
    { say: "Each Phase 1 quorum of `C4` meets those votes, here at `b2`. So `k` is 4 or more.",
      do: [{ op: "msg", from: "b1", to: "p", label: "Phase1B(6, -1, null)" }, { op: "msg", from: "b2", to: "p", label: "Phase1B(6, 4, x)" }, phase1, { op: "set", id: "p", lines: ["H6 = {C4}", "k is 4 or more"] }] },
    { say: "This case of the proof is about `j > k`, so `k` is below 2. That is a contradiction: scenario 1 cannot occur here.",
      do: [{ op: "set", id: "p", lines: ["k < 2, k >= 4", "impossible"] }] },
    { say: "Scenario 2: Phase 1 of round 4 found `k = -1`. So no value has been or will be chosen below round 4, and round 2 is below 4.",
      do: [...acceptors([[], [], []]), ...votes("idle"), ...off, { op: "set", id: "p", lines: ["2: nothing"] }] },
    { say: "Scenario 3: a Phase 2 quorum of `C4`, here `b2` and `b3`, knows that a value is chosen and stored.",
      do: [...acceptors([[], ["knows: chosen"], ["knows: chosen"]]), phase2, { op: "set", id: "p", lines: ["H6 = {C4}"] }] },
    { say: "Phase 1 meets that quorum too, again at `b2`. The proposer stops, but the proof is about a proposer that proposed `x`.",
      do: [{ op: "msg", from: "b1", to: "p", label: "Phase1B" }, { op: "msg", from: "b2", to: "p", label: "already chosen" }, phase1, { op: "set", id: "p", lines: ["proposes nothing"] }] },
    { say: "So no scenario lets round 2 choose a different value. Round 6 did not need `C2`.",
      do: [...off, { op: "set", id: "p", lines: ["2 is closed"] }] },
  ],
};
export default scene;
