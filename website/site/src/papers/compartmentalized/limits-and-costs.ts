// Section 9, "Low Latency Replication Protocols": four network delays against six.
// The paper gives the totals; the path of each delay is a count of this drawing. The
// MultiPaxos leader is also the replica that answers, as in section 8.1. Each
// protocol has its own client c1 and its own leader p1.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Four network delays, or six",
  grid: [3, 4],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [0, 0] },
    { id: "L", kind: "leader", label: "p1", at: [0, 1] },
    { id: "A", kind: "acceptor", label: "a1–a3", at: [0, 2] },
    { id: "c_", kind: "client", label: "c1", at: [1, 0] },
    { id: "L_", kind: "leader", label: "p1", at: [1, 1] },
    { id: "P_", kind: "proxy-leader", label: "l1", at: [1, 2] },
    { id: "A_", kind: "acceptor", label: "a grid", at: [1, 3] },
    { id: "R_", kind: "replica", label: "r1", at: [2, 1] },
  ],
  groups: [
    { id: "MP", title: "MultiPaxos", members: ["c", "L", "A"] },
    { id: "CP", title: "Compartmentalized", members: ["c_", "L_", "P_", "A_", "R_"] },
  ],
  marks: { chosen: "knows that x is chosen" },
  steps: [
    { say: "Each protocol has its own client `c1` and leader `p1`, and gets the same write. Each message is one network delay: the paper gives the totals, 4 and 6, and this path is our count.",
      do: [
        { op: "meter", id: "c", value: 0, label: "0 delays" },
        { op: "meter", id: "c_", value: 0, label: "0 delays" },
      ] },
    { say: "Delay 1: each client sends its command `x` to the leader.",
      do: [
        { op: "msg", from: "c", to: "L", label: "x" },
        { op: "msg", from: "c_", to: "L_", label: "x" },
        { op: "meter", id: "c", value: 1 / 6, label: "1 delay" },
        { op: "meter", id: "c_", value: 1 / 6, label: "1 delay" },
      ] },
    { say: "Delay 2: the leader of MultiPaxos sends to the acceptors. The other leader sends to a proxy leader.",
      do: [
        { op: "msg", from: "L", to: "A", label: "Phase2a⟨0, x⟩" },
        { op: "msg", from: "L_", to: "P_", label: "Phase2a⟨0, x⟩" },
        { op: "mark", id: "A", state: "voted" },
        { op: "meter", id: "c", value: 2 / 6, label: "2 delays" },
        { op: "meter", id: "c_", value: 2 / 6, label: "2 delays" },
      ] },
    { say: "Delay 3: the acceptors of MultiPaxos vote. On the other side, the proxy leader sends to its acceptors.",
      do: [
        { op: "msg", from: "A", to: "L", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "P_", to: "A_", label: "Phase2a⟨0, x⟩" },
        { op: "mark", id: "L", state: "chosen" },
        { op: "mark", id: "A_", state: "voted" },
        { op: "meter", id: "c", value: 3 / 6, label: "3 delays" },
        { op: "meter", id: "c_", value: 3 / 6, label: "3 delays" },
      ] },
    { say: "Delay 4: the server of the MultiPaxos leader is also a replica, so it executes `x` and answers. On the other side, the acceptors vote.",
      do: [
        { op: "msg", from: "L", to: "c", label: "result" },
        { op: "msg", from: "A_", to: "P_", label: "Phase2b⟨0, x⟩" },
        { op: "mark", id: "P_", state: "chosen" },
        { op: "mark", id: "c", state: "chosen" },
        { op: "meter", id: "c", value: 4 / 6, label: "4 delays" },
        { op: "set", id: "c", lines: ["done"] },
        { op: "meter", id: "c_", value: 4 / 6, label: "4 delays" },
      ] },
    { say: "Delay 5: the proxy leader tells a replica.",
      do: [
        { op: "msg", from: "P_", to: "R_", label: "chosen⟨0, x⟩" },
        { op: "mark", id: "R_", state: "chosen" },
        { op: "meter", id: "c_", value: 5 / 6, label: "5 delays" },
      ] },
    { say: "Delay 6: the replica executes `x` and answers the client.",
      do: [
        { op: "msg", from: "R_", to: "c_", label: "result" },
        { op: "mark", id: "c_", state: "chosen" },
        { op: "meter", id: "c_", value: 1, label: "6 delays" },
        { op: "set", id: "c_", lines: ["done"] },
      ] },
    { say: "In one data center, the two more delays add a small latency. Between distant sites, they add a lot.",
      do: [
        { op: "set", id: "c_", lines: ["done", "2 more"] },
      ] },
  ],
};
export default scene;
