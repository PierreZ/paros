// Section 9, "Chain Replication" and "Ring Paxos". The way back of the
// acknowledgement is that of section 8.6 (CRAQ). The paper counts four messages
// for every replica, and does not say who answers a write: here the tail does, as
// in the paper of Chain Replication, and only the middle replica gets a count. The
// paper gives no message flow of Ring Paxos, so the drawing has none.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The replicas in a chain",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "c1", at: [1, 0] },
    { id: "h", kind: "log", label: "head", at: [0, 1] },
    { id: "m", kind: "log", label: "middle", at: [1, 1] },
    { id: "t", kind: "log", label: "tail", at: [2, 1] },
    { id: "n1", kind: "log", label: "n1", at: [0, 2], hidden: true },
    { id: "n2", kind: "log", label: "n2", at: [1, 2], hidden: true },
    { id: "n3", kind: "log", label: "n3", at: [2, 2], hidden: true },
  ],
  groups: [
    { id: "CH", title: "Chain", members: ["h", "m", "t"] },
    { id: "RP", title: "Ring Paxos", members: ["n1", "n2", "n3"], hidden: true },
  ],
  marks: { hot: "bottleneck" },
  steps: [
    { say: "Chain Replication: the replicas stand in a chain. A client sends a write to the head.",
      do: [
        { op: "msg", from: "c", to: "h", label: "write" },
        { op: "set", id: "h", lines: ["write"] },
      ] },
    { say: "The head sends the write to the next replica. The bar counts the messages of the middle replica.",
      do: [
        { op: "msg", from: "h", to: "m", label: "write" },
        { op: "set", id: "m", lines: ["write"] },
        { op: "meter", id: "m", value: 0.25, label: "1 message" },
      ] },
    { say: "The middle replica sends it to the tail.",
      do: [
        { op: "msg", from: "m", to: "t", label: "write" },
        { op: "set", id: "t", lines: ["write"] },
        { op: "meter", id: "m", value: 0.5, label: "2 messages" },
      ] },
    { say: "The write is now at the end of the chain. The tail sends an acknowledgement back.",
      do: [
        { op: "msg", from: "t", to: "m", label: "ack" },
        { op: "meter", id: "m", value: 0.75, label: "3 messages" },
      ] },
    { say: "The paper counts four messages for each replica and each command. This drawing shows the count on the middle replica.",
      do: [
        { op: "msg", from: "m", to: "h", label: "ack" },
        { op: "meter", id: "m", value: 1, label: "4 messages" },
      ] },
    { say: "The client also gets an answer. This paper does not say which replica sends it: here the tail does.",
      do: [
        { op: "msg", from: "t", to: "c", label: "done" },
        { op: "set", id: "c", lines: ["done"] },
      ] },
    { say: "Only the tail answers reads.",
      do: [
        { op: "msg", from: "c", to: "t", label: "read" },
        { op: "set", id: "c", lines: [] },
        { op: "set", id: "t", lines: ["all reads"] },
      ] },
    { say: "So when most commands are reads, the tail is the bottleneck.",
      do: [
        { op: "msg", from: "t", to: "c", label: "result" },
        { op: "mark", id: "t", state: "hot" },
        { op: "set", id: "t", lines: ["all reads", "bottleneck"] },
      ] },
    { say: "Ring Paxos also puts its nodes in a chain. The paper gives no message flow for it, so this drawing shows none.",
      do: [
        { op: "show", id: ["n1", "n2", "n3", "RP"] },
      ] },
    { say: "In Ring Paxos, the control messages are separate from the data, as in S-Paxos.",
      do: [
        { op: "set", id: "n1", lines: ["data", "control"] },
        { op: "set", id: "n2", lines: ["data", "control"] },
        { op: "set", id: "n3", lines: ["data", "control"] },
      ] },
  ],
};
export default scene;
