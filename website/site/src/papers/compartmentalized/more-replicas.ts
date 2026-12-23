// Figure 6 of the paper (f = 1, three replicas), after the same commands with
// two replicas. Only one column of the acceptor grid is drawn.
// The bar of a replica is the share of the results that it sends; the bar of
// the leader and of the proxy leader is out of 10 messages for one command.
import type { Op, Scene } from "../../papers";

/** A replica that executed `done` commands and sent `sent` results. */
const work = (id: string, done: number, sent: number, label = `answered ${sent}`): Op[] => [
  { op: "set", id, lines: [`executed ${done}`] },
  { op: "meter", id, value: done ? sent / done : 0, label },
];

const scene: Scene = {
  title: "Every replica executes, one replica answers",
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
  steps: [
    { say: "Two replicas, the minimum for `f = 1`. A client sent command `u`, and the leader gives it log entry 0.",
      do: [
        { op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, u⟩" },
      ] },
    { say: "The proxy leader asks every acceptor of one column. The drawing shows only this column of the grid.",
      do: [
        { op: "lit", set: "column", ids: ["a1", "a4"], title: "column 1: write quorum" },
        { op: "msg", from: "l2", to: ["a1", "a4"], label: "Phase2a⟨0, u⟩" },
      ] },
    { say: "Both acceptors vote, so `u` is chosen.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, u⟩" },
        { op: "msg", from: "a4", to: "l2", label: "Phase2b⟨0, u⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a4", state: "voted" },
        { op: "mark", id: "l2", state: "chosen" },
      ] },
    { say: "The proxy leader tells both replicas, and both execute `u`.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2"], label: "chosen⟨0, u⟩" },
        ...work("r1", 1, 0),
        ...work("r2", 1, 0),
      ] },
    { say: "Only `r1` answers the client.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "result of u" },
        ...work("r1", 1, 1),
      ] },
    { say: "Five more commands are chosen, for entries 1 to 5 (their votes are not drawn). Both replicas execute all five.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2"], label: "entries 1 to 5" },
        ...work("r1", 6, 1),
        ...work("r2", 6, 0),
      ] },
    { say: "The replicas answer in turn: `r1` for entries 2 and 4, `r2` for 1, 3 and 5. With entry 0, each one answered 3 of 6: one half.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "2, 4" },
        { op: "msg", from: "r2", to: "c", label: "1, 3, 5" },
        ...work("r1", 6, 3),
        ...work("r2", 6, 3),
      ] },
    { say: "Add a third replica, and count again from 0. The leader does not see it: it still handles 2 messages for each command.",
      do: [
        { op: "show", id: "r3" },
        { op: "mark", id: "r3", state: "new" },
        { op: "mark", id: "l2", state: "idle" },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a4", state: "idle" },
        { op: "lit", set: "column", ids: null },
        { op: "meter", id: "p1", value: 0.2, label: "2 msgs" },
        ...work("r1", 0, 0),
        ...work("r2", 0, 0),
        ...work("r3", 0, 0),
      ] },
    { say: "`u` is chosen again (its votes are not drawn). The proxy leader now sends one more message, `1 + 2 + 2 + 3 = 8`: if this is too much, we add proxy leaders.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨0, u⟩" },
        { op: "meter", id: "l2", value: 0.8, label: "8 msgs" },
        ...work("r1", 1, 0),
        ...work("r2", 1, 0),
        ...work("r3", 1, 0),
      ] },
    { say: "All three replicas executed `u`. Again, only `r1` answers.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "result of u" },
        ...work("r1", 1, 1),
      ] },
    { say: "The same five commands again. All three replicas execute them.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "entries 1 to 5" },
        { op: "mark", id: "r3", state: "idle" },
        ...work("r1", 6, 1),
        ...work("r2", 6, 0),
        ...work("r3", 6, 0),
      ] },
    { say: "Each arrow has the log entries that this replica answers. With entry 0, each one answered only 2 of 6: one third.",
      do: [
        { op: "msg", from: "r1", to: "c", label: "3" },
        { op: "msg", from: "r2", to: "c", label: "1, 4" },
        { op: "msg", from: "r3", to: "c", label: "2, 5" },
        ...work("r1", 6, 2),
        ...work("r2", 6, 2),
        ...work("r3", 6, 2),
      ] },
    { say: "So each replica sends 2 results, not 3. The work to execute the commands is the same: 6.",
      do: [
        ...work("r1", 6, 2, "sent 2, was 3"),
        ...work("r2", 6, 2, "sent 2, was 3"),
        ...work("r3", 6, 2, "sent 2"),
      ] },
  ],
};
export default scene;
