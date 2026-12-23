// The case analysis of section 3.3 on a row of rounds, for i = 5. The numbers
// are our example.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "What can rounds 0 to 4 choose?",
  grid: [6, 2],
  actors: [
    { id: "p", kind: "proposer", label: "p", at: [5, 0] },
    { id: "r0", kind: "log", label: "0", at: [0, 1] },
    { id: "r1", kind: "log", label: "1", at: [1, 1] },
    { id: "r2", kind: "log", label: "2", at: [2, 1] },
    { id: "r3", kind: "log", label: "3", at: [3, 1] },
    { id: "r4", kind: "log", label: "4", at: [4, 1] },
    { id: "r5", kind: "log", label: "5", at: [5, 1] },
  ],
  groups: [
    { id: "G1", title: "j < k", members: ["r0", "r1"], hidden: true },
    { id: "G2", title: "j = k", members: ["r2"], hidden: true },
    { id: "G3", title: "j > k", members: ["r3", "r4"], hidden: true },
    { id: "G4", title: "j > k, for every j < 5", members: ["r0", "r1", "r2", "r3", "r4"], hidden: true },
  ],
  steps: [
    { say: "Each box is a round. The proposer of round 5 ended Phase 1: the largest vote round is `k = 2`, with the value `x`.",
      do: [
        { op: "set", id: "r0", lines: ["?"] },
        { op: "set", id: "r1", lines: ["?"] },
        { op: "set", id: "r3", lines: ["?"] },
        { op: "set", id: "r4", lines: ["?"] },
        { op: "set", id: "r2", lines: ["x"] },
        { op: "set", id: "p", lines: ["k = 2", "x"] },
      ] },
    { say: "It proposes `x` in round 5. Can a lower round `j` choose another value, now or later?",
      do: [
        { op: "msg", from: "p", to: "r5", label: "Phase2A(5, x)" },
        { op: "set", id: "r5", lines: ["x"] },
      ] },
    { say: "The case `j = k`: round 2 has one proposer and one value, and this value is `x`.",
      do: [
        { op: "show", id: "G2" },
        { op: "set", id: "r2", lines: ["only x"] },
      ] },
    { say: "The case `j < k`: the proposer of round 2 proposed `x`, so `P(2)` already covers the rounds 0 and 1.",
      do: [
        { op: "show", id: "G1" },
        { op: "set", id: "r0", lines: ["only x"] },
        { op: "set", id: "r1", lines: ["only x"] },
      ] },
    { say: "The case `j > k`: no value has been or will be chosen in the rounds 3 and 4. Only this case needs the matchmakers.",
      do: [
        { op: "show", id: "G3" },
        { op: "set", id: "r3", lines: ["no value"] },
        { op: "set", id: "r4", lines: ["no value"] },
      ] },
    { say: "So no value other than `x` can be chosen below round 5: `P(5)` is true.",
      do: [
        { op: "set", id: "p", lines: ["P(5) is", "true"] },
        { op: "mark", id: "p", state: "chosen" },
      ] },
    { say: "With no vote in Phase 1, `k = -1` and every lower round is in the case `j > k`. Then the proposer can propose any value.",
      do: [
        { op: "hide", id: ["G1", "G2", "G3"] },
        { op: "show", id: "G4" },
        { op: "set", id: "r0", lines: ["no value"] },
        { op: "set", id: "r1", lines: ["no value"] },
        { op: "set", id: "r2", lines: ["no value"] },
        { op: "set", id: "r3", lines: ["no value"] },
        { op: "set", id: "r4", lines: ["no value"] },
        { op: "set", id: "r5", lines: ["any"] },
        { op: "set", id: "p", lines: ["k=-1"] },
        { op: "mark", id: "p", state: "idle" },
      ] },
  ],
};
export default scene;
