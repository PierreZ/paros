// Section 9, "Chain Replication", "Ring Paxos" and "NoPaxos". The way back of the
// acknowledgement is that of section 8.6 (CRAQ). The paper gives no message
// flow of Ring Paxos: the two paths are the idea only. The numbers are examples.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A chain, then a switch",
  grid: [3, 4],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [1, 0] },
    { id: "h", kind: "replica", label: "head", at: [0, 1] },
    { id: "m", kind: "replica", label: "middle", at: [1, 1] },
    { id: "t", kind: "replica", label: "tail", at: [2, 1] },
    { id: "c2", kind: "client", label: "c2", at: [0, 2], hidden: true },
    { id: "sw", kind: "leader", label: "switch", at: [2, 2], hidden: true },
    { id: "v1", kind: "replica", label: "r1", at: [0, 3], hidden: true },
    { id: "v2", kind: "replica", label: "r2", at: [1, 3], hidden: true },
    { id: "v3", kind: "replica", label: "r3", at: [2, 3], hidden: true },
  ],
  groups: [
    { id: "CH", title: "Chain", members: ["h", "m", "t"] },
    { id: "NO", title: "NoPaxos", members: ["v1", "v2", "v3"], hidden: true },
  ],
  steps: [
    { say: "Chain Replication: the replicas stand in a chain. A client sends a write to the head.",
      do: [
        { op: "msg", from: "c", to: "h", label: "write" },
        { op: "set", id: "h", lines: ["1 message"] },
      ] },
    { say: "The write goes along the chain, from the head to the tail.",
      do: [
        { op: "msg", from: "h", to: "m", label: "write" },
        { op: "msg", from: "m", to: "t", label: "write" },
        { op: "set", id: "h", lines: ["2 messages"] },
        { op: "set", id: "m", lines: ["2 messages"] },
      ] },
    { say: "The acknowledgement goes back along the chain. The middle replica has now received two messages and sent two: four messages for one command.",
      do: [
        { op: "msg", from: "t", to: "m", label: "ack" },
        { op: "msg", from: "m", to: "h", label: "ack" },
        { op: "set", id: "h", lines: ["3 messages"] },
        { op: "set", id: "m", lines: ["4 messages"] },
        // v2: meter on h, m and t
      ] },
    { say: "Only the tail answers reads.",
      do: [
        { op: "msg", from: "c", to: "t", label: "read" },
        { op: "set", id: "h", lines: [] },
        { op: "set", id: "m", lines: [] },
        { op: "set", id: "t", lines: ["all reads"] },
      ] },
    { say: "So when most commands are reads, the tail is the bottleneck.",
      do: [
        { op: "msg", from: "t", to: "c", label: "result" },
        { op: "set", id: "t", lines: ["all reads", "bottleneck"] },
        // v2: hot on t
      ] },
    { say: "Ring Paxos also puts its nodes in a chain. The data, which is the command `x`, goes on its own path.",
      do: [
        { op: "title", id: "CH", title: "Ring Paxos" },
        { op: "set", id: "t", lines: [] },
        { op: "msg", from: "h", to: "m", label: "data: x" },
        { op: "msg", from: "m", to: "t", label: "data: x" },
        { op: "set", id: "h", lines: ["data: x"] },
        { op: "set", id: "m", lines: ["data: x"] },
        { op: "set", id: "t", lines: ["data: x"] },
      ] },
    { say: "The control messages, which give the order, are separate from the data. S-Paxos does the same.",
      do: [
        { op: "msg", from: "h", to: "m", label: "control" },
        { op: "msg", from: "m", to: "t", label: "control" },
        { op: "set", id: "h", lines: ["data: x", "order"] },
        { op: "set", id: "m", lines: ["data: x", "order"] },
        { op: "set", id: "t", lines: ["data: x", "order"] },
      ] },
    { say: "NoPaxos has no chain. A sequencer on a network switch gives each command a number.",
      do: [
        { op: "show", id: ["c2", "sw", "v1", "v2", "v3", "NO"] },
        { op: "set", id: "sw", lines: ["next: 7"] },
      ] },
    { say: "A client sends its command to the switch, not to a leader.",
      do: [
        { op: "msg", from: "c2", to: "sw", label: "x" },
        { op: "set", id: "sw", lines: ["x is 7", "next: 8"] },
      ] },
    { say: "The switch broadcasts the command with its number.",
      do: [
        { op: "msg", from: "sw", to: ["v1", "v2", "v3"], label: "7: x" },
        { op: "set", id: "v1", lines: ["7: x"] },
        { op: "set", id: "v2", lines: ["7: x"] },
        { op: "set", id: "v3", lines: ["7: x"] },
      ] },
    { say: "The replicas execute it immediately and answer the client. They are not yet sure of the order.",
      do: [
        { op: "msg", from: "v1", to: "c2", label: "result" },
        { op: "msg", from: "v2", to: "c2", label: "result" },
        { op: "msg", from: "v3", to: "c2", label: "result" },
        { op: "set", id: "v1", lines: ["7: x", "not sure"] },
        { op: "set", id: "v2", lines: ["7: x", "not sure"] },
        { op: "set", id: "v3", lines: ["7: x", "not sure"] },
      ] },
  ],
};
export default scene;
