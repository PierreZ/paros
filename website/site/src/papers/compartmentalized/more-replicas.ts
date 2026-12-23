// Figure 6 of the paper (f = 1, three replicas), after the same commands with
// two replicas. Only one column of the acceptor grid is drawn.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Every replica runs, one replica answers",
  grid: [3, 4],
  actors: [
    { id: "p1", kind: "leader", label: "p1", at: [0, 0] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [2, 0] },
    { id: "a4", kind: "acceptor", label: "a4", at: [2, 1] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 2] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 2] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 2], hidden: true },
    { id: "c", kind: "client", label: "clients", at: [1, 3] },
  ],
  groups: [
    { id: "col1", title: "column 1: write", members: ["a1", "a4"], hidden: true },
  ],
  steps: [
    { say: "Two replicas, the minimum for `f = 1`. A client sent command `u`, and the leader gives it log entry 0.",
      do: [
        { op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, u⟩" },
      ] },
    { say: "The proxy leader asks every acceptor of one column. The drawing shows only this column of the grid.",
      do: [
        { op: "show", id: "col1" },
        { op: "msg", from: "l2", to: ["a1", "a4"], label: "Phase2a⟨0, u⟩" },
      ] },
    { say: "Both acceptors vote, so `u` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, u⟩" },
        { op: "msg", from: "a4", to: "l2", label: "Phase2b⟨0, u⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "col1", state: "quorum" },
        { op: "mark", id: "l2", state: "chosen" },
      ] },
    { say: "The proxy leader tells both replicas, and both run `u`.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2"], label: "chosen⟨0, u⟩" },
        { op: "set", id: "r1", lines: ["ran 1", "answered 0"] }, // v2: meter
        { op: "set", id: "r2", lines: ["ran 1", "answered 0"] },
      ] },
    { say: "Only `r1` answers the client.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "result of u" },
        { op: "set", id: "r1", lines: ["ran 1", "answered 1"] },
      ] },
    { say: "The replicas answer in turn: `r1` for entries 0, 2 and 4, `r2` for 1, 3 and 5. Each replica ran 6 commands and answered 3: one half.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "0, 2, 4" },
        { op: "msg", from: "r2", to: "c", label: "1, 3, 5" },
        { op: "set", id: "r1", lines: ["ran 6", "answered 3"] },
        { op: "set", id: "r2", lines: ["ran 6", "answered 3"] },
      ] },
    { say: "Add a third replica, and count again from 0. The leader does not see it: it still handles 2 messages for each command.",
      do: [
        { op: "show", id: "r3" },
        { op: "mark", id: "r3", state: "new" },
        { op: "mark", id: "l2", state: "idle" },
        { op: "set", id: "p1", lines: ["2 msgs"] }, // v2: meter
        { op: "set", id: "r1", lines: ["ran 0", "answered 0"] },
        { op: "set", id: "r2", lines: ["ran 0", "answered 0"] },
        { op: "set", id: "r3", lines: ["ran 0", "answered 0"] },
      ] },
    { say: "The proxy leader sends one more message for each command: `1 + 2 + 2 + 3 = 8`. If this is too much work, we add proxy leaders.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨0, u⟩" },
        { op: "set", id: "l2", lines: ["8 msgs"] }, // v2: meter
        { op: "set", id: "r1", lines: ["ran 1", "answered 0"] },
        { op: "set", id: "r2", lines: ["ran 1", "answered 0"] },
        { op: "set", id: "r3", lines: ["ran 1", "answered 0"] },
      ] },
    { say: "All three replicas ran `u`. Again, only `r1` answers.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "result of u" },
        { op: "set", id: "r1", lines: ["ran 1", "answered 1"] },
      ] },
    { say: "The same six commands: each replica ran 6, but answered only 2: one third.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "0, 3" },
        { op: "msg", from: "r2", to: "c", label: "1, 4" },
        { op: "msg", from: "r3", to: "c", label: "2, 5" },
        { op: "mark", id: "r3", state: "idle" },
        { op: "set", id: "r1", lines: ["ran 6", "answered 2"] },
        { op: "set", id: "r2", lines: ["ran 6", "answered 2"] },
        { op: "set", id: "r3", lines: ["ran 6", "answered 2"] },
      ] },
    { say: "So each replica sends 2 results, not 3. The work to run the commands is the same: 6.",
      do: [
        { op: "set", id: "r1", lines: ["ran 6", "answered 2", "(was 3)"] },
        { op: "set", id: "r2", lines: ["ran 6", "answered 2", "(was 3)"] },
        { op: "set", id: "r3", lines: ["ran 6", "answered 2"] },
      ] },
  ],
};
export default scene;
