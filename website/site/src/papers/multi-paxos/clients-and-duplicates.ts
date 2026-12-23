// The run is ours. The leader gives the slots, as in "Paxos Made Simple".
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The leader stops before it answers",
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
    { say: "Leader A is active with ballot `(0,A)`, and leader B is passive. Each one also has the state: slots 1 to 3 are executed, and the balance is 100.",
      do: [
        { op: "set", id: "a1", lines: ["ballot (0,A)"] },
        { op: "set", id: "a2", lines: ["ballot (0,A)"] },
        { op: "set", id: "a3", lines: ["ballot (0,A)"] },
        { op: "set", id: "A", lines: ["active", "balance 100"] },
        { op: "set", id: "B", lines: ["passive", "balance 100"] },
        { op: "slots", id: "A", cells: [{ label: "3 w", state: "executed" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
        { op: "slots", id: "B", cells: [{ label: "3 w", state: "executed" }, { label: "4", state: "empty" }, { label: "5", state: "empty" }] },
      ] },
    { say: "The client sends command 7: deposit 50. The number 7 is its id.",
      do: [
        { op: "msg", from: "c", to: "A", label: "#7: deposit 50" },
      ] },
    { say: "Leader A proposes it in slot 4. The request to acceptor 3 is lost.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2"], label: "p2a (0,A), 4=#7" },
        { op: "msg", from: "A", to: "a3", label: "p2a (0,A), 4=#7", lost: true },
        { op: "set", id: "a1", lines: ["ballot (0,A)", "4=#7 (0,A)"] },
        { op: "set", id: "a2", lines: ["ballot (0,A)", "4=#7 (0,A)"] },
        { op: "slots", id: "A", cells: [{ label: "3 w", state: "executed" }, { label: "4 #7", state: "pending" }, { label: "5", state: "empty" }] },
      ] },
    { say: "Acceptors 1 and 2 are a majority, so slot 4 is decided. Leader A executes the deposit.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "p2b (0,A), 4" },
        { op: "msg", from: "a2", to: "A", label: "p2b (0,A), 4" },
        { op: "set", id: "A", lines: ["active", "balance 150"] },
        { op: "slots", id: "A", cells: [{ label: "3 w", state: "executed" }, { label: "4 #7", state: "executed" }, { label: "5", state: "empty" }] },
      ] },
    { say: "Leader A stops before it answers the client and before it tells leader B. The client cannot know if its deposit was executed.",
      do: [
        { op: "mark", id: "A", state: "down" },
        { op: "set", id: "c", lines: ["no answer"] },
      ] },
    { say: "Leader B starts ballot `(1,B)` from slot 4.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p1a (1,B), slot 4+" },
        { op: "set", id: "a1", lines: ["ballot (1,B)", "4=#7 (0,A)"] },
        { op: "set", id: "a2", lines: ["ballot (1,B)", "4=#7 (0,A)"] },
        { op: "set", id: "a3", lines: ["ballot (1,B)"] },
        { op: "set", id: "B", lines: ["ballot (1,B)", "balance 100"] },
      ] },
    { say: "Acceptors 1 and 2 report command 7 in slot 4. Leader B must propose it there again.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "p1b: 4=#7 (0,A)" },
        { op: "msg", from: "a2", to: "B", label: "p1b: 4=#7 (0,A)" },
        { op: "msg", from: "a3", to: "B", label: "p1b: none" },
        { op: "slots", id: "B", cells: [{ label: "3 w", state: "executed" }, { label: "4 #7", state: "pending" }, { label: "5", state: "empty" }] },
      ] },
    { say: "Now the client sends the same command, with the same id, to leader B. Leader B gives the copy the next free slot.",
      do: [
        { op: "msg", from: "c", to: "B", label: "#7: deposit 50" },
        { op: "slots", id: "B", cells: [{ label: "3 w", state: "executed" }, { label: "4 #7", state: "pending" }, { label: "5 #7", state: "pending" }] },
      ] },
    { say: "Leader B proposes command 7 in slots 4 and 5.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "p2a (1,B), 4=#7, 5=#7" },
        { op: "set", id: "a1", lines: ["ballot (1,B)", "4=#7 (1,B)", "5=#7 (1,B)"] },
        { op: "set", id: "a2", lines: ["ballot (1,B)", "4=#7 (1,B)", "5=#7 (1,B)"] },
        { op: "set", id: "a3", lines: ["ballot (1,B)", "4=#7 (1,B)", "5=#7 (1,B)"] },
      ] },
    { say: "Both slots are decided. The log has command 7 two times.",
      do: [
        { op: "msg", from: "a2", to: "B", label: "p2b (1,B), 4, 5" },
        { op: "msg", from: "a3", to: "B", label: "p2b (1,B), 4, 5" },
        { op: "slots", id: "B", cells: [{ label: "3 w", state: "executed" }, { label: "4 #7", state: "chosen" }, { label: "5 #7", state: "chosen" }] },
      ] },
    { say: "Leader B executes slot 4 and keeps the output with the id. Slot 5 has the same id, so leader B passes it (–).",
      do: [
        { op: "set", id: "B", lines: ["ballot (1,B)", "balance 150", "#7: 100 → 150"] },
        { op: "slots", id: "B", cells: [{ label: "3 w", state: "executed" }, { label: "4 #7", state: "executed" }, { label: "5 #7 –", state: "chosen" }] },
      ] },
    { say: "Leader B sends the output that it kept. The client asked two times, and the deposit ran one time.",
      do: [
        { op: "msg", from: "B", to: "c", label: "#7: 100 → 150" },
        { op: "set", id: "c", lines: ["has the output"] },
      ] },
  ],
};
export default scene;
