// Section 3.4 and Algorithm 4: GarbageA, GarbageB and the watermark w (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The matchmakers forget C0",
  grid: [3, 4],
  actors: [
    { id: "p3", kind: "proposer", label: "p3", at: [1, 0] },
    { id: "m1", kind: "matchmaker", label: "m1", at: [0, 1] },
    { id: "m2", kind: "matchmaker", label: "m2", at: [1, 1] },
    { id: "m3", kind: "matchmaker", label: "m3", at: [2, 1] },
    { id: "p4", kind: "proposer", label: "p4", at: [1, 2], hidden: true },
    { id: "C0", kind: "acceptor", label: "all of C0", at: [2, 3] },
    { id: "C3", kind: "acceptor", label: "all of C3", at: [0, 3] },
  ],
  steps: [
    { say: "Our example: round 3 replaced `C0` by `C3`. Each matchmaker has both configurations in its log, and its watermark `w` is 0.",
      do: [
        { op: "set", id: "p3", lines: ["round 3"] },
        { op: "set", id: "m1", lines: ["w = 0", "0: C0", "3: C3"] },
        { op: "set", id: "m2", lines: ["w = 0", "0: C0", "3: C3"] },
        { op: "set", id: "m3", lines: ["w = 0", "0: C0", "3: C3"] },
        { op: "set", id: "C3", lines: ["x in 3"] },
      ] },
    { say: "The proposer of round 3 knows that no later round needs the rounds below 3. It sends `GarbageA(3)`, and one message is lost.",
      do: [
        { op: "msg", from: "p3", to: ["m1", "m2"], label: "GarbageA(3)" },
        { op: "msg", from: "p3", to: "m3", label: "GarbageA(3)", lost: true },
        { op: "set", id: "m1", lines: ["w = 3", "3: C3"] },
        { op: "set", id: "m2", lines: ["w = 3", "3: C3"] },
      ] },
    { say: "`m1` and `m2` deleted the entries below 3 and raised `w` to 3. They confirm, and two confirmations are `f+1`.",
      do: [
        { op: "msg", from: "m1", to: "p3", label: "GarbageB(3)" },
        { op: "msg", from: "m2", to: "p3", label: "GarbageB(3)" },
        { op: "lit", set: "g", ids: ["m1", "m2"], title: "confirmed GarbageA(3)" },
        { op: "set", id: "p3", lines: ["round 3", "f+1 confirm"] },
      ] },
    { say: "Now the acceptors of `C0` can stop. Is this safe when `m3` still has `C0`?",
      do: [
        { op: "mark", id: "C0", state: "retired" },
        { op: "show", id: "p4" },
        { op: "set", id: "p4", lines: ["round 4"] },
      ] },
    { say: "The proposer of round 4 asks all matchmakers. The message to `m1` is lost.",
      do: [
        { op: "msg", from: "p4", to: ["m2", "m3"], label: "MatchA(4, C4)" },
        { op: "msg", from: "p4", to: "m1", label: "MatchA(4, C4)", lost: true },
        { op: "lit", set: "a", ids: ["m2", "m3"], title: "answer round 4" },
        { op: "set", id: "m2", lines: ["w = 3", "3: C3", "4: C4"] },
        { op: "set", id: "m3", lines: ["w = 0", "0: C0", "3: C3", "4: C4"] },
      ] },
    { say: "Each answer now contains the watermark too. `m2` has the watermark 3 and reports only `C3`.",
      do: [
        { op: "msg", from: "m2", to: "p4", label: "MatchB(4, 3, {(3, C3)})" },
        { op: "set", id: "p4", lines: ["round 4", "{C3}"] },
      ] },
    { say: "`m3` has the watermark 0, and it still reports `C0`.",
      do: [
        { op: "msg", from: "m3", to: "p4", label: "MatchB(4, 0, {(0, C0), (3, C3)})" },
        { op: "set", id: "p4", lines: ["round 4", "{C0, C3}"] },
      ] },
    { say: "The largest watermark that `p4` received is 3. So `p4` removes `C0`, the configuration of round 0, from its set.",
      do: [{ op: "set", id: "p4", lines: ["w = 3", "H4 = {C3}"] }] },
    { say: "Phase 1 asks only `C3`. It never waits for the acceptors that stopped.",
      do: [{ op: "msg", from: "p4", to: "C3", label: "Phase1A(4)" }, { op: "lit", set: "g", ids: null }, { op: "lit", set: "a", ids: null }] },
    { do: [
      { op: "msg", from: "C3", to: "p4", label: "Phase1B(4, 3, x)" },
      { op: "mark", id: "C3", state: "quorum" },
    ] },
  ],
};
export default scene;
