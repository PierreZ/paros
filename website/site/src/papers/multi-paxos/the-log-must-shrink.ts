// The run is ours, from section 4.2 of "Paxos Made Moderately Complex" (f = 1,
// 2f + 1 = 3 replicas).
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three slots are released",
  grid: [3, 3],
  actors: [
    { id: "r1", kind: "replica", label: "r1", at: [0, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 0] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 0] },
    { id: "A", kind: "leader", label: "A", at: [0, 1] },
    { id: "B", kind: "leader", label: "B", at: [2, 1] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
  ],
  steps: [
    { say: "Slots 1 to 3 are decided, and each acceptor still keeps all three. Replica 3 is slow and executed only slot 1.",
      do: [
        { op: "set", id: "a1", lines: ["ballot (0,A)", "1=a 2=b 3=c"] },
        { op: "set", id: "a2", lines: ["ballot (0,A)", "1=a 2=b 3=c"] },
        { op: "set", id: "a3", lines: ["ballot (0,A)", "1=a 2=b 3=c"] },
        { op: "set", id: "A", lines: ["ballot (0,A)"] },
        { op: "set", id: "B", lines: ["passive", "knows slot 1"] },
        { op: "slots", id: "r1", cells: [{ label: "1 a", state: "executed" }, { label: "2 b", state: "executed" }, { label: "3 c", state: "executed" }, { label: "4", state: "empty" }] },
        { op: "slots", id: "r2", cells: [{ label: "1 a", state: "executed" }, { label: "2 b", state: "executed" }, { label: "3 c", state: "executed" }, { label: "4", state: "empty" }] },
        { op: "slots", id: "r3", cells: [{ label: "1 a", state: "executed" }, { label: "2", state: "empty" }, { label: "3", state: "empty" }, { label: "4", state: "empty" }] },
      ] },
    { say: "Each replica tells the leader how far it executed.",
      do: [
        { op: "msg", from: "r1", to: "A", label: "executed: 3" },
        { op: "msg", from: "r2", to: "A", label: "executed: 3" },
        { op: "msg", from: "r3", to: "A", label: "executed: 1" },
      ] },
    { say: "Two replicas executed slots 1 to 3. With `f = 1` this is more than `f`, so at least one of them survives.",
      do: [
        { op: "mark", id: "r1", state: "quorum" },
        { op: "mark", id: "r2", state: "quorum" },
      ] },
    { say: "The leader tells the acceptors to release the slots below 4. Each acceptor deletes them and keeps the number 4, its floor.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "release below 4" },
        { op: "set", id: "a1", lines: ["ballot (0,A)", "floor 4"] },
        { op: "set", id: "a2", lines: ["ballot (0,A)", "floor 4"] },
        { op: "set", id: "a3", lines: ["ballot (0,A)", "floor 4"] },
        { op: "mark", id: "r1", state: "idle" },
        { op: "mark", id: "r2", state: "idle" },
      ] },
    { say: "Leader A stops.",
      do: [
        { op: "mark", id: "A", state: "down" },
      ] },
    { say: "Leader B knows only slot 1, so it asks from slot 2.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p1a (1,B), slot 2+" },
        { op: "set", id: "a1", lines: ["ballot (1,B)", "floor 4"] },
        { op: "set", id: "a2", lines: ["ballot (1,B)", "floor 4"] },
        { op: "set", id: "a3", lines: ["ballot (1,B)", "floor 4"] },
        { op: "set", id: "B", lines: ["ballot (1,B)", "knows slot 1"] },
      ] },
    { say: "The acceptors report no command, but they report the floor. So leader B knows that slots 2 and 3 are decided, not free.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "p1b (1,B), floor 4: none" },
        { op: "msg", from: "a2", to: "B", label: "p1b (1,B), floor 4: none" },
        { op: "msg", from: "a3", to: "B", label: "p1b (1,B), floor 4: none" },
        { op: "set", id: "B", lines: ["ballot (1,B)", "starts at 4"] },
      ] },
    { say: "Replica 3 needs slots 2 and 3, and no acceptor has them. It asks replica 1.",
      do: [
        { op: "msg", from: "r3", to: "r1", label: "need slot 2" },
      ] },
    { say: "Replica 1 sends its state. Replica 3 now has the state after slot 3 and continues from slot 4.",
      do: [
        { op: "msg", from: "r1", to: "r3", label: "state after slot 3" },
        { op: "set", id: "r3", lines: ["has state 3"] },
        { op: "slots", id: "r3", cells: [{ label: "4", state: "empty" }] },
      ] },
    { say: "Leader B proposes the next command `d` in slot 4, the first free slot.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p2a (1,B), 4=d" },
        { op: "set", id: "a1", lines: ["ballot (1,B)", "floor 4", "4=d (1,B)"] },
        { op: "set", id: "a2", lines: ["ballot (1,B)", "floor 4", "4=d (1,B)"] },
        { op: "set", id: "a3", lines: ["ballot (1,B)", "floor 4", "4=d (1,B)"] },
      ] },
    { say: "Two of three is a majority, so slot 4 is decided.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "p2b (1,B), 4" },
        { op: "msg", from: "a2", to: "B", label: "p2b (1,B), 4" },
        { op: "set", id: "B", lines: ["ballot (1,B)", "4=d decided"] },
      ] },
    { say: "All three replicas execute slot 4. They have the same state.",
      do: [
        { op: "msg", from: "B", to: ["r1", "r2", "r3"], label: "decision 4=d" },
        { op: "slots", id: "r1", cells: [{ label: "1 a", state: "executed" }, { label: "2 b", state: "executed" }, { label: "3 c", state: "executed" }, { label: "4 d", state: "executed" }] },
        { op: "slots", id: "r2", cells: [{ label: "1 a", state: "executed" }, { label: "2 b", state: "executed" }, { label: "3 c", state: "executed" }, { label: "4 d", state: "executed" }] },
        { op: "set", id: "r3", lines: ["has state 4"] },
        { op: "slots", id: "r3", cells: [{ label: "4 d", state: "executed" }] },
      ] },
  ],
};
export default scene;
