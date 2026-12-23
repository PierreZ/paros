// Section 4.3: a stable leader moves from Cold in round i to Cnew in round i+1.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The leader takes the next round",
  grid: [3, 3],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 0] },
    { id: "c", kind: "client", label: "c1", at: [0, 1] },
    { id: "p", kind: "leader", label: "p1", at: [1, 1] },
    { id: "m", kind: "matchmaker", label: "all three", at: [2, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 2], hidden: true },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 2], hidden: true },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 2], hidden: true },
  ],
  groups: [
    { id: "Cold", title: "Cold", members: ["a1", "a2", "a3"] },
    { id: "Cnew", title: "Cnew", members: ["b1", "b2", "b3"], hidden: true },
  ],
  steps: [
    { say: "Our example: this is normal operation in round `i`. A write needs only Phase 2, and the matchmakers are idle.",
      do: [
        { op: "set", id: "p", lines: ["round i"] },
        { op: "set", id: "m", lines: ["i: Cold"] },
        { op: "msg", from: "c", to: "p", label: "write 1" },
      ] },
    { do: [
      { op: "msg", from: "p", to: ["a1", "a2", "a3"], label: "Phase2A(i)" },
      { op: "set", id: "a1", lines: ["write 1"] },
      { op: "set", id: "a2", lines: ["write 1"] },
      { op: "set", id: "a3", lines: ["write 1"] },
    ] },
    { do: [
      { op: "msg", from: "a1", to: "p", label: "Phase2B(i)" },
      { op: "msg", from: "a2", to: "p", label: "Phase2B(i)" },
    ] },
    { say: "The leader must change to `Cnew`. The new acceptors have no data, and they copy none.",
      do: [
        { op: "show", id: ["Cnew", "b1", "b2", "b3"] },
        { op: "mark", id: "Cnew", state: "new" },
        { op: "set", id: "b1", lines: ["empty"] },
        { op: "set", id: "b2", lines: ["empty"] },
        { op: "set", id: "b3", lines: ["empty"] },
      ] },
    { say: "The leader takes its next round, `i+1`, and registers `Cnew` for it.",
      do: [
        { op: "msg", from: "p", to: "m", label: "MatchA(i+1, Cnew)" },
        { op: "set", id: "m", lines: ["i: Cold", "i+1: Cnew"] },
      ] },
    { say: "After this one round trip, `Cnew` is active.",
      do: [
        { op: "msg", from: "m", to: "p", label: "MatchB(i+1, {(i, Cold)})" },
        { op: "set", id: "p", lines: ["round i+1"] },
      ] },
    { say: "The next write goes to the new acceptors. It uses a new slot, so the leader can skip Phase 1 for it (section 4.4).",
      do: [{ op: "msg", from: "c", to: "p", label: "write 2" }] },
    { do: [
      { op: "msg", from: "p", to: ["b1", "b2", "b3"], label: "Phase2A(i+1)" },
      { op: "set", id: "b1", lines: ["write 2"] },
      { op: "set", id: "b2", lines: ["write 2"] },
      { op: "set", id: "b3", lines: ["write 2"] },
    ] },
    { do: [
      { op: "msg", from: "b1", to: "p", label: "Phase2B(i+1)" },
      { op: "msg", from: "b2", to: "p", label: "Phase2B(i+1)" },
      { op: "mark", id: "Cnew", state: "quorum" },
    ] },
    { say: "`Cold` must not stop yet. It can stop after the garbage collection, and the matchmakers are idle again.",
      do: [
        { op: "title", id: "Cold", title: "Cold: do not stop yet" },
      ] },
  ],
};
export default scene;
