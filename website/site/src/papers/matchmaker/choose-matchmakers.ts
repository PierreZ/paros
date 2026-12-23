// Section 5: the old matchmakers choose the new set with one Paxos decision.
// The paper gives no rounds for this decision; 1 and 2 are ours.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The old set chooses one new set",
  grid: [3, 3],
  actors: [
    { id: "n", kind: "matchmaker", label: "Mnew", at: [0, 2] },
    { id: "q", kind: "matchmaker", label: "M'new", at: [2, 2] },
    { id: "p1", kind: "proposer", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 1] },
    { id: "m0", kind: "matchmaker", label: "m0", at: [0, 0] },
    { id: "m1", kind: "matchmaker", label: "m1", at: [1, 0] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [2, 0] },
  ],
  groups: [{ id: "Mold", title: "Mold, stopped", members: ["m0", "m1", "m2"] }],
  steps: [
    { say: "Our example, because the paper gives no rounds or messages for this decision. `Mold` is stopped, and two proposers prepared two different new sets with the merged state.",
      do: [
        { op: "set", id: "p1", lines: ["wants", "Mnew"] },
        { op: "set", id: "p2", lines: ["wants", "M'new"] },
        { op: "set", id: "n", lines: ["waits"] },
        { op: "set", id: "q", lines: ["waits"] },
      ] },
    { say: "The matchmakers of `Mold` are also Paxos acceptors, for this one decision. `p1` runs Phase 1.",
      do: [{ op: "msg", from: "p1", to: ["m0", "m1"], label: "Phase1A(1)" }] },
    { do: [
        { op: "msg", from: "m0", to: "p1", label: "no vote" },
        { op: "msg", from: "m1", to: "p1", label: "no vote" },
      ] },
    { say: "Then Phase 2. The value of this decision is the new set itself.",
      do: [
        { op: "msg", from: "p1", to: ["m0", "m1"], label: "Phase2A(1, Mnew)" },
        { op: "mark", id: "m0", state: "voted" },
        { op: "mark", id: "m1", state: "voted" },
        { op: "set", id: "m0", lines: ["Mnew in 1"] },
        { op: "set", id: "m1", lines: ["Mnew in 1"] },
      ] },
    { say: "`f+1 = 2` votes: `Mnew` is chosen.",
      do: [
        { op: "msg", from: "m0", to: "p1", label: "Phase2B(1)" },
        { op: "msg", from: "m1", to: "p1", label: "Phase2B(1)" },
        { op: "set", id: "p1", lines: ["Mnew", "is chosen"] },
        { op: "mark", id: "p1", state: "chosen" },
      ] },
    { say: "Only now does `p1` tell `Mnew` that it can process commands.",
      do: [
        { op: "msg", from: "p1", to: "n", label: "start" },
        { op: "set", id: "n", lines: ["active"] },
        { op: "mark", id: "n", state: "chosen" },
      ] },
    { say: "Later, `p2` tries in a higher round.",
      do: [{ op: "msg", from: "p2", to: ["m1", "m2"], label: "Phase1A(2)" }] },
    { say: "Its quorum meets the quorum of `p1` at `m1`. So `p2` learns of the vote for `Mnew`.",
      do: [
        { op: "msg", from: "m1", to: "p2", label: "voted Mnew" },
        { op: "msg", from: "m2", to: "p2", label: "no vote" },
        { op: "lit", set: "v", ids: ["m0", "m1"], title: "voted in round 1" },
        { op: "lit", set: "q", ids: ["m1", "m2"], title: "asked in round 2" },
        { op: "set", id: "p2", lines: ["must take", "Mnew"] },
      ] },
    { say: "`p2` must take the value of the highest vote that it finds, so it can only propose `Mnew` again. The set `M'new` never starts.",
      do: [
        { op: "mark", id: "q", state: "retired" },
        { op: "set", id: "q", lines: ["never active"] },
      ] },
  ],
};
export default scene;
