// Section 5 and Figure 7: stop the old matchmakers and merge their logs. The
// logs L0, L1 and L2 are the ones of the figure.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three old logs become one initial state",
  grid: [3, 3],
  actors: [
    { id: "m0", kind: "matchmaker", label: "m0", at: [0, 0] },
    { id: "m1", kind: "matchmaker", label: "m1", at: [1, 0] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [2, 0] },
    { id: "p", kind: "proposer", label: "p1", at: [1, 1] },
    { id: "n0", kind: "matchmaker", label: "n0", at: [0, 2] },
    { id: "n1", kind: "matchmaker", label: "n1", at: [1, 2] },
    { id: "n2", kind: "matchmaker", label: "n2", at: [2, 2] },
  ],
  groups: [
    { id: "Mold", title: "Mold", members: ["m0", "m1", "m2"] },
    { id: "Mnew", title: "Mnew", members: ["n0", "n1", "n2"] },
  ],
  steps: [
    { say: "Figure 7 of the paper: the old matchmakers have three different logs. Each one has its own watermark `w`, and it garbage collected the rounds below `w`.",
      do: [
        { op: "set", id: "m0", lines: ["w = 0", "0: C0", "1: C1", "4: C4"] },
        { op: "set", id: "m1", lines: ["w = 2", "2: C2"] },
        { op: "set", id: "m2", lines: ["w = 1", "1: C1", "2: C2"] },
      ] },
    { say: "A proposer stops the old set. A stopped matchmaker still answers another `StopA()`, but it processes no `MatchA` or `GarbageA`, so its log cannot change any more.",
      do: [
        { op: "msg", from: "p", to: ["m0", "m1", "m2"], label: "StopA()" },
        { op: "title", id: "Mold", title: "Mold, stopped" },
      ] },
    { say: "Each one sends its log and its watermark. Answers from `f+1 = 2` matchmakers are sufficient.",
      do: [
        { op: "msg", from: "m0", to: "p", label: "StopB(L0, 0)" },
        { op: "msg", from: "m2", to: "p", label: "StopB(L2, 1)" },
      ] },
    { say: "In Figure 7, the third answer arrives too. Without it, `w` is 1 and `C1` stays: this is also safe, but a later Phase 1 must also ask `C1`.",
      do: [{ op: "msg", from: "m1", to: "p", label: "StopB(L1, 2)" }] },
    { say: "The new watermark is the largest one.",
      do: [{ op: "set", id: "p", lines: ["w = 2"] }] },
    { say: "The new log is the union of the logs, without the rounds below 2. `C0` and `C1` are gone.",
      do: [{ op: "set", id: "p", lines: ["w = 2", "2: C2", "4: C4"] }] },
    { say: "The proposer sends this state to every new matchmaker.",
      do: [
        { op: "msg", from: "p", to: ["n0", "n1", "n2"], label: "L, w" },
        { op: "set", id: "n0", lines: ["w = 2", "2: C2", "4: C4"] },
        { op: "set", id: "n1", lines: ["w = 2", "2: C2", "4: C4"] },
        { op: "set", id: "n2", lines: ["w = 2", "2: C2", "4: C4"] },
      ] },
    { say: "The new set has its state, but it may not process a command yet. First, `Mold` must choose it." },
  ],
};
export default scene;
