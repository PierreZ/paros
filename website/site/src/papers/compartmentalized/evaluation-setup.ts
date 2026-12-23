// Section 8.1: the three systems of the evaluation, their machines, and the
// closed loop of a client.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three systems, one load",
  grid: [4, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0], hidden: true },
    { id: "c3", kind: "client", label: "c3", at: [2, 0], hidden: true },
    { id: "un", kind: "log", label: "server", at: [0, 1] },
    { id: "m1", kind: "log", label: "m1", at: [1, 1], hidden: true },
    { id: "m2", kind: "log", label: "m2", at: [2, 1], hidden: true },
    { id: "m3", kind: "log", label: "m3", at: [3, 1], hidden: true },
    { id: "P", kind: "proposer", label: "proposer", at: [0, 2], hidden: true },
    { id: "L", kind: "proxy-leader", label: "proxy", at: [1, 2], hidden: true },
    { id: "A", kind: "acceptor", label: "acceptor", at: [2, 2], hidden: true },
    { id: "R", kind: "replica", label: "replica", at: [3, 2], hidden: true },
    { id: "B", kind: "batcher", label: "batcher", at: [1, 3], hidden: true },
    { id: "U", kind: "unbatcher", label: "unbatch", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "UN", title: "No copies", members: ["un"] },
    { id: "MP", title: "MultiPaxos", members: ["m1", "m2", "m3"], hidden: true },
    { id: "CM", title: "Compartmentalized MultiPaxos", members: ["P", "L", "A", "R"], hidden: true },
  ],
  steps: [
    { say: "The paper gives the same load to three systems (section 8.1). The first is unreplicated: one process on one server.",
      do: [{ op: "set", id: "un", lines: ["1 process"] }] },
    { say: "MultiPaxos has 2f + 1 machines: three for `f = 1` (section 8.1). Each machine is a proposer, an acceptor and a replica.",
      do: [
        { op: "show", id: ["MP", "m1", "m2", "m3"] },
        { op: "set", id: "m1", lines: ["proposer", "acceptor", "replica"] },
        { op: "set", id: "m2", lines: ["proposer", "acceptor", "replica"] },
        { op: "set", id: "m3", lines: ["proposer", "acceptor", "replica"] },
      ] },
    { say: "Compartmentalized MultiPaxos has a machine for each node. Without batches, the paper deploys 2 proposers, 10 proxy leaders, a 2 by 2 grid of acceptors and 4 replicas (section 8.1).",
      do: [
        { op: "show", id: ["CM", "P", "L", "A", "R"] },
        { op: "set", id: "P", lines: ["2"] },
        { op: "set", id: "L", lines: ["10"] },
        { op: "set", id: "A", lines: ["2 × 2"] },
        { op: "set", id: "R", lines: ["4"] },
      ] },
    { say: "With batches, the paper adds 2 batchers and 3 unbatchers, and it changes the counts of some other roles (section 8.1).",
      do: [
        { op: "show", id: ["B", "U"] },
        { op: "mark", id: "B", state: "new" },
        { op: "mark", id: "U", state: "new" },
        { op: "set", id: "B", lines: ["2"] },
        { op: "set", id: "U", lines: ["3"] },
        { op: "set", id: "L", lines: ["3"] },
        { op: "set", id: "A", lines: ["3"] },
        { op: "set", id: "R", lines: ["2"] },
      ] },
    { say: "The unreplicated server does not tolerate a fault. If it fails, all its state is lost, so it is an upper limit and not a fair rival.",
      do: [
        { op: "mark", id: "B", state: "idle" },
        { op: "mark", id: "U", state: "idle" },
        { op: "mark", id: "un", state: "down" },
        { op: "set", id: "un", lines: ["all state", "is lost"] },
      ] },
    { say: "Now all the machines are good. A client sends one write to a system, here to the unreplicated server.",
      do: [
        { op: "mark", id: "un", state: "idle" },
        { op: "set", id: "un", lines: ["1 process"] },
        { op: "msg", from: "c1", to: "un", label: "write" },
        { op: "set", id: "c1", lines: ["waits"] },
      ] },
    { say: "The client waits for the result.",
      do: [
        { op: "msg", from: "un", to: "c1", label: "result" },
        { op: "set", id: "c1", lines: ["result"] },
      ] },
    { say: "Only then does it send its next write. This is a closed loop.",
      do: [
        { op: "msg", from: "c1", to: "un", label: "write" },
        { op: "set", id: "c1", lines: ["waits"] },
      ] },
    { say: "So one client never has two commands in progress. To put more load on a system, the paper adds clients.",
      do: [
        { op: "show", id: ["c2", "c3"] },
        { op: "mark", id: "c2", state: "new" },
        { op: "mark", id: "c3", state: "new" },
      ] },
  ],
};
export default scene;
