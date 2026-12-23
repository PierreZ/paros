// Section 3.6, the second optimization: Phase 1 bypassing, with the rounds
// (r, id, s) of the paper.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The proposer a moves to its next round",
  grid: [3, 3],
  actors: [
    { id: "m", kind: "matchmaker", label: "all three", at: [0, 0] },
    { id: "b", kind: "proposer", label: "b", at: [2, 0] },
    { id: "a", kind: "proposer", label: "a", at: [1, 1] },
    { id: "C0", kind: "acceptor", label: "all of C0", at: [0, 2] },
    { id: "C1", kind: "acceptor", label: "all of C1", at: [1, 2] },
    { id: "C2", kind: "acceptor", label: "all of C2", at: [2, 2], hidden: true },
  ],
  steps: [
    { say: "Our example: the proposer `a` owns round `(0,a,1)` and selected `C1` for it. The matchmakers reported one prior configuration, `C0`.",
      do: [
        { op: "set", id: "m", lines: ["(0,a,0): C0", "(0,a,1): C1"] },
        { op: "set", id: "a", lines: ["(0,a,1)", "H = {C0}"] },
        { op: "set", id: "C1", lines: ["no vote"] },
      ] },
    { say: "Phase 1 finds no vote. So no value is or will be chosen below `(0,a,1)`.",
      do: [{ op: "msg", from: "a", to: "C0", label: "Phase1A((0,a,1))" }] },
    { do: [
      { op: "msg", from: "C0", to: "a", label: "Phase1B((0,a,1), -1, null)" },
      { op: "set", id: "a", lines: ["(0,a,1)", "k = -1"] },
    ] },
    { say: "Before `a` proposes a value, it must change to the acceptors `C2`. It takes the next round, `(0,a,2)`.",
      do: [
        { op: "show", id: "C2" },
        { op: "mark", id: "C2", state: "new" },
        { op: "set", id: "a", lines: ["next round:", "(0,a,2)"] },
      ] },
    { say: "The proposer `a` owns the next round too. The rounds of `b` start at `(0,b,0)`, after all rounds `(0,a,s)`.",
      do: [{ op: "set", id: "b", lines: ["(0,b,0)", "and later"] }] },
    { say: "The matchmaking of the next round is always necessary.",
      do: [
        { op: "msg", from: "a", to: "m", label: "MatchA((0,a,2), C2)" },
        { op: "set", id: "m", lines: ["(0,a,0): C0", "(0,a,1): C1", "(0,a,2): C2"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "a", label: "MatchB((0,a,2), {C0, C1})" },
      { op: "set", id: "a", lines: ["(0,a,2)", "H = {C0, C1}"] },
    ] },
    { say: "Must `a` ask `C0` again? No: its own Phase 1 already closed all rounds below `(0,a,1)`.",
      do: [{ op: "set", id: "C0", lines: ["closed"] }] },
    { say: "Must `a` ask `C1`? No: only `a` can propose in `(0,a,1)`, and it proposed nothing.",
      do: [{ op: "set", id: "C1", lines: ["no vote,", "never one"] }] },
    { say: "So `a` skips Phase 1 and sends its value to `C2` immediately.",
      do: [
        { op: "msg", from: "a", to: "C2", label: "Phase2A((0,a,2), x)" },
        { op: "set", id: "C2", lines: ["x voted"] },
        { op: "mark", id: "C2", state: "voted" },
      ] },
    { do: [
      { op: "msg", from: "C2", to: "a", label: "Phase2B((0,a,2))" },
      { op: "mark", id: "C2", state: "chosen" },
      { op: "set", id: "a", lines: ["(0,a,2)", "x chosen"] },
    ] },
  ],
};
export default scene;
