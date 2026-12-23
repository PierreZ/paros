// Figure 26 of the paper (f = 1). The player has no kind for the two roles of
// S-Paxos: a disseminator is drawn as a batcher (it takes the commands of the
// clients) and a stabilizer as an acceptor (it stores and acknowledges). The
// title of each group names the role.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "S-Paxos with a machine for each role",
  grid: [4, 4],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [1, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [2, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [3, 0] },
    { id: "d1", kind: "batcher", label: "d1", at: [0, 1] },
    { id: "d2", kind: "batcher", label: "d2", at: [1, 1] },
    { id: "p1", kind: "leader", label: "p1", at: [2, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [3, 1] },
    { id: "s1", kind: "acceptor", label: "s1", at: [0, 2] },
    { id: "s2", kind: "acceptor", label: "s2", at: [1, 2] },
    { id: "s3", kind: "acceptor", label: "s3", at: [2, 2] },
    { id: "c3", kind: "client", label: "c3", at: [3, 2] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 3] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 3] },
  ],
  groups: [
    { id: "A", title: "acceptors", members: ["a1", "a2", "a3"] },
    { id: "D", title: "disseminators", members: ["d1", "d2"] },
    { id: "P", title: "proposers", members: ["p1", "p2"] },
    { id: "S", title: "stabilizers", members: ["s1", "s2", "s3"] },
    { id: "R", title: "replicas", members: ["r1", "r2"] },
  ],
  steps: [
    { say: "Each role has its own machines. A label with `x` carries the command, and a label with only `id` does not.",
      do: [{ op: "set", id: "p1", lines: ["leader"] }] },
    { say: "The client sends `x` to any disseminator.",
      do: [
        { op: "msg", from: "c3", to: "d1", label: "x" },
        { op: "set", id: "d1", lines: ["x"] },
      ] },
    { say: "Disseminator `d1` gives `x` an id, and sends both to the stabilizers.",
      do: [
        { op: "msg", from: "d1", to: ["s1", "s2", "s3"], label: "x, id" },
        { op: "set", id: "d1", lines: ["id → x"] },
        { op: "set", id: "s1", lines: ["id → x"] },
        { op: "set", id: "s2", lines: ["id → x"] },
        { op: "set", id: "s3", lines: ["id → x"] },
      ] },
    { say: "The stabilizers acknowledge the id.",
      do: [
        { op: "msg", from: "s1", to: "d1", label: "ack(id)" },
        { op: "msg", from: "s2", to: "d1", label: "ack(id)" },
        { op: "msg", from: "s3", to: "d1", label: "ack(id)" },
        { op: "mark", id: "S", state: "quorum" },
        { op: "set", id: "d1", lines: ["id → x", "stable"] },
      ] },
    { say: "Disseminator `d1` sends the id to the leader. The command stays behind.",
      do: [
        { op: "msg", from: "d1", to: "p1", label: "id" },
        { op: "mark", id: "S", state: "idle" },
        { op: "set", id: "p1", lines: ["leader", "i: id"] },
      ] },
    { say: "The leader sends Phase 2a with the id.",
      do: [{ op: "msg", from: "p1", to: ["a2", "a3"], label: "Phase2a⟨i, id⟩" }] },
    { say: "The acceptors vote: the id is chosen.",
      do: [
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨i, id⟩" },
        { op: "msg", from: "a3", to: "p1", label: "Phase2b⟨i, id⟩" },
        { op: "mark", id: "a2", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "p1", state: "chosen" },
      ] },
    { say: "The leader tells one stabilizer.",
      do: [
        { op: "msg", from: "p1", to: "s1", label: "chosen⟨i, id⟩" },
        { op: "set", id: "s1", lines: ["id → x", "i: id"] },
      ] },
    { say: "Stabilizer `s1` has `x` in memory, so it sends `x` to the replicas.",
      do: [
        { op: "msg", from: "s1", to: ["r1", "r2"], label: "chosen⟨i, x⟩" },
        { op: "set", id: "r1", lines: ["did x"] },
        { op: "set", id: "r2", lines: ["did x"] },
      ] },
    { say: "One replica answers the client. No message to or from the leader had `x` in it.",
      do: [
        { op: "msg", from: "r2", to: "c3", label: "result of x" },
        { op: "set", id: "p1", lines: ["ids only"] },
      ] },
  ],
};
export default scene;
