// Section 4.4: the reconfiguration of Figure 6, now with Phase 1 bypassing.
// One box stands for a whole configuration or for all the matchmakers.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The log has a clean cut after slot k",
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [1, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [1, 1] },
    { id: "a", kind: "acceptor", label: "Cold", at: [0, 2] },
    { id: "m", kind: "matchmaker", label: "all three", at: [1, 2] },
    { id: "b", kind: "acceptor", label: "Cnew", at: [2, 2] },
  ],
  steps: [
    { say: "Our example: the reconfiguration of Figure 6, with Phase 1 bypassing. The leader runs round `i` on `Cold`; slots 0 and 1 are chosen, and slot 2 is in progress.",
      do: [
        { op: "set", id: "a", lines: ["round i"] },
        { op: "slots", id: "p1", cells: [{ label: "0:u", state: "chosen" }, { label: "1:v", state: "chosen" }, { label: "2:w", state: "pending" }, { label: "3", state: "empty" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
        { op: "msg", from: "p1", to: "a", label: "Phase2A(i, 2: w)" },
      ] },
    { say: "The reconfiguration starts with the matchmaking of round `i+1`.",
      do: [{ op: "msg", from: "p1", to: "m", label: "MatchA(i+1, Cnew)" }] },
    { say: "A write `x` arrives during the matchmaking. It gets slot 3 in round `i`.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "x" },
        { op: "slots", id: "p1", cells: [{ label: "0:u", state: "chosen" }, { label: "1:v", state: "chosen" }, { label: "2:w", state: "pending" }, { label: "3:x", state: "pending" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
      ] },
    { say: "`Cold` does not know about the matchmaking, so it still accepts `x`.",
      do: [{ op: "msg", from: "p1", to: "a", label: "Phase2A(i, 3: x)" }] },
    { say: "`Cold` votes, and both slots are chosen in round `i`.",
      do: [
        { op: "msg", from: "a", to: "p1", label: "Phase2B(i)" },
        { op: "slots", id: "p1", cells: [{ label: "0:u", state: "chosen" }, { label: "1:v", state: "chosen" }, { label: "2:w", state: "chosen" }, { label: "3:x", state: "chosen" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
      ] },
    { say: "The matchmakers answer. The last slot that the leader used is `k = 3`.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "MatchB(i+1, {(i, Cold)})" },
        { op: "set", id: "p1", lines: ["k = 3"] },
      ] },
    { say: "Phase 1 of round `i+1` starts on `Cold`, and the leader needs it only for the slots up to `k`. From now on, `Cold` refuses round `i`.",
      do: [
        { op: "msg", from: "p1", to: "a", label: "Phase1A(i+1)" },
        { op: "set", id: "a", lines: ["round i+1"] },
      ] },
    { say: "A write `y` arrives during Phase 1. The leader never used slot 4, so slot 4 needs no Phase 1.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "y" },
        { op: "slots", id: "p1", cells: [{ label: "0:u", state: "chosen" }, { label: "1:v", state: "chosen" }, { label: "2:w", state: "chosen" }, { label: "3:x", state: "chosen" }, { label: "4:y", state: "pending" }, { label: "5", state: "empty" }] },
      ] },
    { say: "The leader sends `y` to `Cnew` immediately, in round `i+1`.",
      do: [
        { op: "msg", from: "p1", to: "b", label: "Phase2A(i+1, 4: y)" },
        { op: "set", id: "b", lines: ["round i+1"] },
      ] },
    { say: "`Cnew` votes, and `y` is chosen. Phase 1 is still open, and the write did not wait for it.",
      do: [
        { op: "msg", from: "b", to: "p1", label: "Phase2B(i+1)" },
        { op: "slots", id: "p1", cells: [{ label: "0:u", state: "chosen" }, { label: "1:v", state: "chosen" }, { label: "2:w", state: "chosen" }, { label: "3:x", state: "chosen" }, { label: "4:y", state: "chosen" }, { label: "5", state: "empty" }] },
      ] },
    { do: [{ op: "msg", from: "p1", to: "c1", label: "y is chosen" }] },
    { say: "Phase 1 ends beside the writes. Its answers matter only for the slots up to `k`.",
      do: [
        { op: "msg", from: "a", to: "p1", label: "Phase1B(i+1, …)" },
        { op: "mark", id: "a", state: "quorum" },
      ] },
  ],
};
export default scene;
