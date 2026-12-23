// Section 3.5, Scenario 3: x is chosen, stored and known (f = 1). The paper
// gives no names to the messages that store x and that inform the acceptors.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "x is stored outside the acceptors",
  grid: [3, 3],
  actors: [
    { id: "r1", kind: "replica", label: "r1", at: [0, 0] },
    { id: "m", kind: "matchmaker", label: "all three", at: [1, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [2, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [0, 1] },
    { id: "C0", kind: "acceptor", label: "all of C0", at: [1, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 2] },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 2] },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 2] },
  ],
  groups: [{ id: "C1", title: "configuration C1", members: ["b1", "b2", "b3"] }],
  steps: [
    { say: "Our example: round 0 chose `x` in `C0`, and `p1` learned it. No acceptor of `C1` voted for `x`.",
      do: [
        { op: "set", id: "C0", lines: ["x in 0"] },
        { op: "mark", id: "C0", state: "chosen" },
        { op: "set", id: "m", lines: ["w = 0", "0: C0", "1: C1"] },
        { op: "set", id: "p1", lines: ["round 1", "x is chosen"] },
      ] },
    { say: "First, `p1` stores `x` on `f+1 = 2` machines that are not acceptors.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "store x" },
        { op: "set", id: "r1", lines: ["x"] },
        { op: "set", id: "r2", lines: ["x"] },
      ] },
    { do: [
      { op: "msg", from: "r1", to: "p1", label: "stored" },
      { op: "msg", from: "r2", to: "p1", label: "stored" },
    ] },
    { say: "Then `p1` informs the acceptors of `C1` that the value is chosen and stored. This is not a request for a vote.",
      do: [
        { op: "msg", from: "p1", to: ["b1", "b2"], label: "chosen and stored" },
        { op: "msg", from: "p1", to: "b3", label: "chosen and stored", lost: true },
        { op: "set", id: "b1", lines: ["informed"] },
        { op: "set", id: "b2", lines: ["informed"] },
      ] },
    { say: "A Phase 2 quorum of `C1` now knows it.",
      do: [
        { op: "msg", from: "b1", to: "p1", label: "ok" },
        { op: "msg", from: "b2", to: "p1", label: "ok" },
        { op: "mark", id: "C1", state: "quorum" },
      ] },
    { say: "Only now can `p1` collect round 0. When `f+1` matchmakers confirm, `C0` can stop.",
      do: [
        { op: "msg", from: "p1", to: "m", label: "GarbageA(1)" },
        { op: "set", id: "m", lines: ["w = 1", "1: C1"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p1", label: "GarbageB(1)" },
      { op: "mark", id: "C0", state: "retired" },
    ] },
    { say: "Later, `p2` starts round 2 and learns only of `C1`.",
      do: [
        { op: "msg", from: "p2", to: "m", label: "MatchA(2, C2)" },
        { op: "set", id: "p2", lines: ["round 2"] },
        { op: "set", id: "m", lines: ["w = 1", "1: C1", "2: C2"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p2", label: "MatchB(2, 1, {(1, C1)})" },
      { op: "set", id: "p2", lines: ["round 2", "H2 = {C1}"] },
    ] },
    { say: "Phase 1 asks `C1`, and the message to `b1` is lost. Each Phase 1 quorum has an acceptor that was informed.",
      do: [
        { op: "msg", from: "p2", to: ["b2", "b3"], label: "Phase1A(2)" },
        { op: "msg", from: "p2", to: "b1", label: "Phase1A(2)", lost: true },
        { op: "mark", id: "C1", state: "idle" },
      ] },
    { do: [{ op: "msg", from: "b3", to: "p2", label: "Phase1B(2, -1, null)" }] },
    { say: "Here this acceptor is `b2`. Its answer makes `p2` stop its round: `p2` proposes nothing.",
      do: [
        { op: "msg", from: "b2", to: "p2", label: "already chosen" },
        { op: "set", id: "p2", lines: ["round 2", "stops"] },
      ] },
    { say: "Then `p2` fetches `x` from a machine that stores it. One of these machines can be down.",
      do: [
        { op: "mark", id: "r1", state: "down" },
        { op: "msg", from: "p2", to: "r2", label: "which value?" },
      ] },
    { do: [
      { op: "msg", from: "r2", to: "p2", label: "x" },
      { op: "set", id: "p2", lines: ["x is chosen"] },
      { op: "mark", id: "p2", state: "chosen" },
    ] },
  ],
};
export default scene;
