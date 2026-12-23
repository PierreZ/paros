// Section 6, "Fast Paxos", and appendix C with Algorithm 5 (f = 1).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Fast Paxos with two acceptors",
  grid: [3, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [2, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 1] },
    { id: "p", kind: "proposer", label: "p1", at: [1, 2] },
    { id: "m", kind: "matchmaker", label: "all three", at: [0, 3] },
    { id: "b1", kind: "acceptor", label: "b1", at: [1, 3], hidden: true },
    { id: "b2", kind: "acceptor", label: "b2", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "C0", title: "C0", members: ["a1", "a2"] },
    { id: "C1", title: "C1", members: ["b1", "b2"], hidden: true },
  ],
  steps: [
    { say: "Our example: round 0 uses the configuration `C0` of `f+1 = 2` acceptors. With `any`, each acceptor may vote for the value of a client.",
      do: [
        { op: "set", id: "m", lines: ["0: C0"] },
        { op: "msg", from: "p", to: ["a1", "a2"], label: "Phase2A(0, any)" },
        { op: "set", id: "a1", lines: ["any"] },
        { op: "set", id: "a2", lines: ["any"] },
      ] },
    { say: "The good case: `c1` sends `x` directly to the acceptors. This removes one message delay.",
      do: [
        { op: "msg", from: "c1", to: ["a1", "a2"], label: "x" },
        { op: "set", id: "a1", lines: ["x in 0"] },
        { op: "set", id: "a2", lines: ["x in 0"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "Phase 2 needs every acceptor, and every acceptor voted for `x`. So `x` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "p", label: "Phase2B(0)" },
        { op: "msg", from: "a2", to: "p", label: "Phase2B(0)" },
        { op: "mark", id: "C0", state: "chosen" },
        { op: "mark", id: "p", state: "chosen" },
      ] },
    { say: "Now the bad case, again from the start of round 0. Two clients send at the same time.",
      do: [
        { op: "mark", id: "C0", state: "idle" },
        { op: "mark", id: "p", state: "idle" },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "set", id: "a1", lines: ["any"] },
        { op: "set", id: "a2", lines: ["any"] },
      ] },
    { do: [
        { op: "msg", from: "c1", to: "a1", label: "x" },
        { op: "msg", from: "c2", to: "a2", label: "y" },
        { op: "set", id: "a1", lines: ["x in 0"] },
        { op: "set", id: "a2", lines: ["y in 0"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
      ] },
    { say: "No value has all the votes, so round 0 can choose no value. After some time with no decision, a proposer starts round 1 with a new configuration `C1`.",
      do: [{ op: "show", id: ["C1", "b1", "b2"] }, { op: "set", id: "p", lines: ["round 1"] }] },
    { do: [
        { op: "msg", from: "p", to: "m", label: "MatchA(1, C1)" },
        { op: "set", id: "m", lines: ["0: C0", "1: C1"] },
      ] },
    { do: [
        { op: "msg", from: "m", to: "p", label: "MatchB(1, {(0, C0)})" },
        { op: "set", id: "p", lines: ["round 1", "H1 = {C0}"] },
      ] },
    { say: "The proposer runs Phase 1 on `C0`.",
      do: [{ op: "msg", from: "p", to: ["a1", "a2"], label: "Phase1A(1)" }] },
    { say: "One acceptor is a Phase 1 quorum. The first answer reports `x`, so `V = {x}`.",
      do: [
        { op: "msg", from: "a1", to: "p", label: "Phase1B(1, 0, x)" },
        { op: "lit", set: "q", ids: ["a1"], title: "Phase 1 quorum of round 1" },
        { op: "lit", set: "v", ids: ["a1", "a2"], title: "Phase 2 quorum of round 0" },
        { op: "set", id: "p", lines: ["round 1", "V = {x}"] },
      ] },
    { say: "`a1` voted for `x`, so no other value can have all the votes of round 0. The proposer sends `x`.",
      do: [
        { op: "msg", from: "p", to: ["b1", "b2"], label: "Phase2A(1, x)" },
        { op: "set", id: "b1", lines: ["x in 1"] },
        { op: "set", id: "b2", lines: ["x in 1"] },
        { op: "mark", id: "b1", state: "voted" },
        { op: "mark", id: "b2", state: "voted" },
      ] },
    { say: "Every acceptor of `C1` voted for `x`, so `x` is chosen.",
      do: [
        { op: "lit", set: "q", ids: null },
        { op: "lit", set: "v", ids: null },
        { op: "msg", from: "b1", to: "p", label: "Phase2B(1)" },
        { op: "msg", from: "b2", to: "p", label: "Phase2B(1)" },
        { op: "mark", id: "C1", state: "chosen" },
        { op: "mark", id: "p", state: "chosen" },
      ] },
  ],
};
export default scene;
