// Section 4.2: a new leader of Matchmaker MultiPaxos. One matchmaking and one
// Phase 1 for all slots.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A new leader takes the log",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [0, 0] },
    { id: "r", kind: "replica", label: "all", at: [1, 0] },
    { id: "m", kind: "matchmaker", label: "all three", at: [2, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [1, 1] },
    { id: "C1", kind: "acceptor", label: "all of C1", at: [0, 2] },
    { id: "C2", kind: "acceptor", label: "all of C2", at: [2, 2] },
  ],
  steps: [
    { say: "Our example: the leader `p1` used `C1` in round 1, and then it failed. Slot 0 is chosen, and slot 1 is not complete.",
      do: [
        { op: "mark", id: "p1", state: "down" },
        { op: "set", id: "p1", lines: ["round 1"] },
        { op: "set", id: "m", lines: ["1: C1"] },
        { op: "slots", id: "C1", cells: [{ label: "x", state: "chosen" }, { label: "y", state: "pending" }, { label: "", state: "empty" }] },
        { op: "slots", id: "C2", cells: [{ label: "", state: "empty" }, { label: "", state: "empty" }, { label: "", state: "empty" }] },
        { op: "slots", id: "r", cells: [{ label: "x", state: "chosen" }, { label: "", state: "empty" }, { label: "", state: "empty" }] },
      ] },
    { say: "An election makes `p2` the leader of round 2. It selects `C2` for every slot of this round.",
      do: [
        { op: "set", id: "p2", lines: ["leader", "round 2"] },
        { op: "mark", id: "p2", state: "new" },
      ] },
    { say: "It does one matchmaking for the whole log.",
      do: [
        { op: "msg", from: "p2", to: "m", label: "MatchA(2, C2)" },
        { op: "set", id: "m", lines: ["1: C1", "2: C2"] },
      ] },
    { do: [
      { op: "msg", from: "m", to: "p2", label: "MatchB(2, {(1, C1)})" },
      { op: "set", id: "p2", lines: ["leader", "round 2", "H2 = {C1}"] },
    ] },
    { say: "The replicas tell it that slot 0 is chosen, so `kc = 0`.",
      do: [
        { op: "msg", from: "r", to: "p2", label: "chosen up to 0" },
        { op: "set", id: "p2", lines: ["leader", "round 2", "kc = 0"] },
      ] },
    { say: "One Phase 1 asks `C1` about every slot after 0. Of these, only slot 1 has a vote.",
      do: [{ op: "msg", from: "p2", to: "C1", label: "Phase1A(2)" }] },
    { do: [
      { op: "msg", from: "C1", to: "p2", label: "Phase1B, slot 1: y" },
      { op: "set", id: "p2", lines: ["leader", "round 2", "kp = 1"] },
    ] },
    { say: "Phase 2 uses `C2`. The leader completes slot 1, and at the same time a client sends `z`.",
      do: [
        { op: "msg", from: "p2", to: "C2", label: "Phase2A, slot 1: y" },
        { op: "msg", from: "c", to: "p2", label: "z" },
        { op: "slots", id: "C2", cells: [{ label: "", state: "empty" }, { label: "y", state: "pending" }, { label: "", state: "empty" }] },
      ] },
    { say: "The new command gets slot 2. It is a normal Phase 2 on `C2`.",
      do: [
        { op: "msg", from: "p2", to: "C2", label: "Phase2A, slot 2: z" },
        { op: "slots", id: "C2", cells: [{ label: "", state: "empty" }, { label: "y", state: "pending" }, { label: "z", state: "pending" }] },
      ] },
    { do: [
      { op: "msg", from: "C2", to: "p2", label: "Phase2B, slots 1 and 2" },
      { op: "slots", id: "C2", cells: [{ label: "", state: "empty" }, { label: "y", state: "chosen" }, { label: "z", state: "chosen" }] },
    ] },
    { say: "The replicas now have all three slots. `C2` never needs slot 0.",
      do: [
        { op: "msg", from: "p2", to: "r", label: "slots 1 and 2 chosen" },
        { op: "slots", id: "r", cells: [{ label: "x", state: "chosen" }, { label: "y", state: "chosen" }, { label: "z", state: "chosen" }] },
      ] },
    { say: "A replica executes the commands in order and answers the client.",
      do: [{ op: "msg", from: "r", to: "c", label: "result of z" }] },
  ],
};
export default scene;
