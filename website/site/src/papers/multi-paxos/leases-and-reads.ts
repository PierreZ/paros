// The run is ours: the lease of section 4.4 of "Paxos Made Moderately Complex", with
// clocks that have no drift, and the leader and a replica on one machine. The times
// are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A lease of 10 seconds",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "client", at: [1, 0] },
    { id: "A", kind: "leader", label: "A", at: [0, 1] },
    { id: "B", kind: "leader", label: "B", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  steps: [
    { say: "Time 0: leader A writes down the time and sends `p1a` with a lease period of 10 seconds. The acceptors get it at time 1.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "p1a (1,A), lease 10 s" },
        { op: "set", id: "a1", lines: ["ballot (1,A)", "lease to 11"] },
        { op: "set", id: "a2", lines: ["ballot (1,A)", "lease to 11"] },
        { op: "set", id: "a3", lines: ["ballot (1,A)", "lease to 11"] },
        { op: "set", id: "A", lines: ["sent at 0"] },
        { op: "set", id: "B", lines: ["no ballot"] },
      ] },
    { say: "Each acceptor adopted the ballot. For 10 seconds of its own clock, until time 11, it will adopt no higher ballot.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p1b (1,A): none" },
        { op: "msg", from: "a2", to: "A", label: "p1b (1,A): none" },
        { op: "msg", from: "a3", to: "A", label: "p1b (1,A): none" },
        { op: "set", id: "A", lines: ["ballot (1,A)", "lease to 10"] },
      ] },
    { say: "Time 3: leader A proposes a write in slot 1.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "p2a (1,A), 1=w" },
        { op: "set", id: "a1", lines: ["ballot (1,A)", "lease to 11", "1=w (1,A)"] },
        { op: "set", id: "a2", lines: ["ballot (1,A)", "lease to 11", "1=w (1,A)"] },
        { op: "set", id: "a3", lines: ["ballot (1,A)", "lease to 11", "1=w (1,A)"] },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "slots", id: "A", cells: [{ label: "1 w", state: "pending" }, { label: "2", state: "empty" }] },
      ] },
    { say: "The write is decided, and leader A executes it.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p2b (1,A), 1" },
        { op: "msg", from: "a2", to: "A", label: "p2b (1,A), 1" },
        { op: "slots", id: "A", cells: [{ label: "1 w", state: "executed" }, { label: "2", state: "empty" }] },
      ] },
    { say: "Time 4: a client reads.",
      do: [
        { op: "msg", from: "c", to: "A", label: "read" },
      ] },
    { say: "Leader A has the lease, so it answers from its own state. It sends no message to the acceptors.",
      do: [
        { op: "msg", from: "A", to: "c", label: "state after slot 1" },
        { op: "set", id: "c", lines: ["slot 1 read"] },
      ] },
    { say: "Time 5: leader B tries to take over with ballot `(2,B)`.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p1a (2,B), slot 1+" },
        { op: "set", id: "B", lines: ["ballot (2,B)"] },
      ] },
    { say: "The acceptors refuse, because the lease period did not end. At time 6, the client reads again.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "p1b (1,A)" },
        { op: "msg", from: "a2", to: "B", label: "p1b (1,A)" },
        { op: "msg", from: "a3", to: "B", label: "p1b (1,A)" },
        { op: "msg", from: "c", to: "A", label: "read" },
        { op: "set", id: "B", lines: ["waits"] },
      ] },
    { say: "No other leader can get a command decided. So the state of leader A is still the newest one, and it can answer again.",
      do: [
        { op: "msg", from: "A", to: "c", label: "state after slot 1" },
      ] },
    { say: "Time 10: the lease ends on the clock of leader A, 1 second before it ends at the acceptors. Now leader A must not answer a read alone.",
      do: [
        { op: "set", id: "A", lines: ["ballot (1,A)", "no lease"] },
      ] },
    { say: "Time 12: the lease period ended at all the acceptors. Now they adopt ballot `(2,B)`.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p1a (2,B), slot 1+" },
        { op: "set", id: "a1", lines: ["ballot (2,B)", "1=w (1,A)"] },
        { op: "set", id: "a2", lines: ["ballot (2,B)", "1=w (1,A)"] },
        { op: "set", id: "a3", lines: ["ballot (2,B)", "1=w (1,A)"] },
        { op: "set", id: "B", lines: ["ballot (2,B)"] },
      ] },
    { say: "They report the write in slot 1, so leader B must propose it there.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "p1b (2,B): 1=w (1,A)" },
        { op: "msg", from: "a2", to: "B", label: "p1b (2,B): 1=w (1,A)" },
        { op: "msg", from: "a3", to: "B", label: "p1b (2,B): 1=w (1,A)" },
        { op: "slots", id: "B", cells: [{ label: "1 w", state: "pending" }, { label: "2", state: "empty" }] },
      ] },
    { say: "Leader B proposes the write again with its own ballot.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p2a (2,B), 1=w" },
        { op: "set", id: "a1", lines: ["ballot (2,B)", "1=w (2,B)"] },
        { op: "set", id: "a2", lines: ["ballot (2,B)", "1=w (2,B)"] },
        { op: "set", id: "a3", lines: ["ballot (2,B)", "1=w (2,B)"] },
      ] },
    { say: "The write is decided again in slot 1. Leader B now has the newest state, and new commands come after it.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "p2b (2,B), 1" },
        { op: "msg", from: "a3", to: "B", label: "p2b (2,B), 1" },
        { op: "slots", id: "B", cells: [{ label: "1 w", state: "executed" }, { label: "2", state: "empty" }] },
      ] },
  ],
};
export default scene;
