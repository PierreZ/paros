// Sections 4.1, 4.3, 4.4 and 4.5 together: what the recovery reads, first in a
// reconfiguration by a live leader, then after a change of leader.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "What Phase 1 reads in a long log",
  grid: [3, 3],
  actors: [
    { id: "r", kind: "replica", label: "all", at: [1, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [0, 1] },
    { id: "p2", kind: "leader", label: "p2", at: [2, 1], hidden: true },
    { id: "a", kind: "acceptor", label: "Cold", at: [0, 2] },
    { id: "m", kind: "matchmaker", label: "all three", at: [1, 2] },
    { id: "b", kind: "acceptor", label: "Cnew", at: [2, 2] },
  ],
  steps: [
    { say: "Our example: the slots up to 998 are chosen. Slots 999 and 1000 are in progress on `Cold`.",
      do: [
        { op: "slots", id: "p1", cells: [{ label: "0-998", state: "chosen" }, { label: "999:v", state: "pending" }, { label: "1000:w", state: "pending" }, { label: "1001", state: "empty" }] },
        { op: "set", id: "r", lines: ["have 0-998"] },
        { op: "set", id: "a", lines: ["voted in", "0-1000"] },
      ] },
    { say: "The leader `p1` reconfigures, and its matchmaking is complete. The chosen slots cost nothing: the replicas have them.",
      do: [{ op: "mark", id: "r", state: "chosen" }, { op: "set", id: "m", lines: ["i: Cold", "i+1: Cnew"] }] },
    { say: "The unused slots cost nothing. The leader knows that slot 1001 is empty, so a new write `x` goes to `Cnew` at once.",
      do: [
        { op: "msg", from: "p1", to: "b", label: "Phase2A(1001: x)" },
        { op: "slots", id: "p1", cells: [{ label: "0-998", state: "chosen" }, { label: "999:v", state: "pending" }, { label: "1000:w", state: "pending" }, { label: "1001:x", state: "pending" }] },
        { op: "set", id: "b", lines: ["1001: x"] },
      ] },
    { say: "Only the slots in progress remain. One `Phase1A` message covers every slot after 998.",
      do: [{ op: "msg", from: "p1", to: "a", label: "Phase1A" }] },
    { say: "The answer contains only the slots after 998 in which `Cold` voted: two slots, not a thousand.",
      do: [{ op: "msg", from: "a", to: "p1", label: "Phase1B: 999, 1000" }] },
    { say: "The leader proposes the two values again, on `Cnew`.",
      do: [
        { op: "msg", from: "p1", to: "b", label: "Phase2A(999: v, 1000: w)" },
        { op: "set", id: "b", lines: ["999: v", "1000: w", "1001: x"] },
      ] },
    { say: "`Cnew` votes, and the two values are chosen. That was the whole recovery.",
      do: [
        { op: "msg", from: "b", to: "p1", label: "Phase2B: 999, 1000" },
        { op: "slots", id: "p1", cells: [{ label: "0-998", state: "chosen" }, { label: "999:v", state: "chosen" }, { label: "1000:w", state: "chosen" }, { label: "1001:x", state: "pending" }] },
      ] },
    { say: "The replicas store the two slots, and the leader informs `Cnew` of this (not drawn). The next page gives the exact conditions of the garbage collection.",
      do: [
        { op: "msg", from: "p1", to: "r", label: "999, 1000 chosen" },
        { op: "set", id: "r", lines: ["have 0-1000"] },
      ] },
    { say: "Now the leader can garbage collect `Cold`.",
      do: [
        { op: "msg", from: "p1", to: "m", label: "GarbageA(i+1)" },
        { op: "set", id: "m", lines: ["i+1: Cnew"] },
      ] },
    { say: "At least `f+1` matchmakers confirm. So no later Phase 1 asks `Cold`.",
      do: [
        { op: "msg", from: "m", to: "p1", label: "GarbageB(i+1)" },
        { op: "mark", id: "a", state: "retired" },
      ] },
    { say: "Now compare it with a change of leader. `p1` fails, and `p2` is the new leader.",
      do: [
        { op: "mark", id: "p1", state: "down" },
        { op: "show", id: "p2" },
        { op: "mark", id: "p2", state: "new" },
      ] },
    { say: "The replicas tell `p2` which slots are chosen. They do not tell it which slots `p1` used after them.",
      do: [
        { op: "msg", from: "r", to: "p2", label: "chosen up to 1000" },
        { op: "slots", id: "p2", cells: [{ label: "0-1000", state: "chosen" }, { label: "1001: ?", state: "hole" }] },
      ] },
    { say: "`p2` starts a higher round `j` with its matchmaking. It uses the configuration `Cnew` again.",
      do: [
        { op: "msg", from: "p2", to: "m", label: "MatchA(j, Cnew)" },
        { op: "set", id: "m", lines: ["i+1: Cnew", "j: Cnew"] },
      ] },
    { say: "The matchmakers return only one old configuration, `Cnew` of round `i+1`, because `Cold` is collected.",
      do: [{ op: "msg", from: "m", to: "p2", label: "MatchB: Cnew" }] },
    { say: "`p2` must run Phase 1 on every configuration that they returned, before any new write. This is the pause of a new leader.",
      do: [{ op: "msg", from: "p2", to: "b", label: "Phase1A" }] },
    { say: "The answer is short again: one slot.",
      do: [
        { op: "msg", from: "b", to: "p2", label: "Phase1B: 1001" },
        { op: "slots", id: "p2", cells: [{ label: "0-1000", state: "chosen" }, { label: "1001:x", state: "pending" }] },
      ] },
    { say: "`p2` proposes `x` again in slot 1001. New writes start at slot 1002.",
      do: [
        { op: "msg", from: "p2", to: "b", label: "Phase2A(1001: x)" },
        { op: "slots", id: "p2", cells: [{ label: "0-1000", state: "chosen" }, { label: "1001:x", state: "pending" }, { label: "1002", state: "empty" }] },
      ] },
  ],
};
export default scene;
