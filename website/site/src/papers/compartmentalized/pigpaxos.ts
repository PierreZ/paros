// Section 9, "PigPaxos": the relays beside a proxy leader. Two groups of three
// nodes are the size of this drawing; the paper gives none.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "A relay and a proxy leader",
  grid: [4, 4],
  actors: [
    { id: "g1a", kind: "log", label: "n1", at: [0, 0] },
    { id: "g1b", kind: "log", label: "n2", at: [1, 0] },
    { id: "g1c", kind: "log", label: "n3", at: [2, 0] },
    { id: "p1", kind: "leader", label: "p1", at: [1, 1] },
    { id: "g2a", kind: "log", label: "n4", at: [0, 2] },
    { id: "g2b", kind: "log", label: "n5", at: [1, 2] },
    { id: "g2c", kind: "log", label: "n6", at: [2, 2] },
    { id: "A", kind: "acceptor", label: "a1–a3", at: [3, 1], hidden: true },
    { id: "l1", kind: "proxy-leader", label: "l1", at: [3, 2], hidden: true },
    { id: "R", kind: "replica", label: "r1–r2", at: [3, 3], hidden: true },
  ],
  groups: [
    { id: "G1", title: "relay group 1", members: ["g1a", "g1b", "g1c"] },
    { id: "G2", title: "relay group 2", members: ["g2a", "g2b", "g2c"] },
  ],
  marks: { chosen: "knows that x is chosen" },
  steps: [
    { say: "The leader of PigPaxos selects one or more relays at random. Here it selects one relay in each group.",
      do: [
        { op: "set", id: "g1b", lines: ["relay"] },
        { op: "set", id: "g2b", lines: ["relay"] },
      ] },
    { say: "It sends one message to each relay, not to all the nodes.",
      do: [
        { op: "msg", from: "p1", to: ["g1b", "g2b"], label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "Each relay sends the message to the other nodes of its group.",
      do: [
        { op: "msg", from: "g1b", to: ["g1a", "g1c"], label: "Phase2a⟨0, x⟩" },
        { op: "msg", from: "g2b", to: ["g2a", "g2c"], label: "Phase2a⟨0, x⟩" },
        { op: "mark", id: "g1a", state: "voted" },
        { op: "mark", id: "g1b", state: "voted" },
        { op: "mark", id: "g1c", state: "voted" },
        { op: "mark", id: "g2a", state: "voted" },
        { op: "mark", id: "g2b", state: "voted" },
        { op: "mark", id: "g2c", state: "voted" },
      ] },
    { say: "The relay waits for enough answers of its group.",
      do: [
        { op: "msg", from: "g1a", to: "g1b", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "g1c", to: "g1b", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "g2a", to: "g2b", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "g2c", to: "g2b", label: "Phase2b⟨0, x⟩" },
      ] },
    { say: "Each relay puts the answers in one message. The leader still counts the quorum, and it answers the client.",
      do: [
        { op: "msg", from: "g1b", to: "p1", label: "answers of n1–n3" },
        { op: "msg", from: "g2b", to: "p1", label: "answers of n4–n6" },
        { op: "set", id: "p1", lines: ["orders", "counts", "answers"] },
      ] },
    { say: "For the next message, the leader selects new relays. So a relay that failed does no long-term damage.",
      do: [
        { op: "set", id: "g1b", lines: [] },
        { op: "set", id: "g2b", lines: [] },
        { op: "set", id: "g1a", lines: ["relay"] },
        { op: "set", id: "g2c", lines: ["relay"] },
        { op: "mark", id: "g1a", state: "idle" },
        { op: "mark", id: "g1b", state: "idle" },
        { op: "mark", id: "g1c", state: "idle" },
        { op: "mark", id: "g2a", state: "idle" },
        { op: "mark", id: "g2b", state: "idle" },
        { op: "mark", id: "g2c", state: "idle" },
      ] },
    { say: "Now add a proxy leader, as in Compartmentalized MultiPaxos. The leader only orders the command.",
      do: [
        { op: "show", id: ["A", "l1", "R"] },
        { op: "set", id: "p1", lines: ["orders"] },
      ] },
    { say: "The leader sends the command to one proxy leader.",
      do: [
        { op: "msg", from: "p1", to: "l1", label: "Phase2a⟨0, x⟩" },
      ] },
    { say: "The proxy leader sends to the acceptors, as a relay does.",
      do: [
        { op: "msg", from: "l1", to: "A", label: "Phase2a⟨0, x⟩" },
        { op: "set", id: "l1", lines: ["sends"] },
        { op: "mark", id: "A", state: "voted" },
      ] },
    { say: "But the proxy leader also counts the quorum itself. A relay in general cannot do this.",
      do: [
        { op: "msg", from: "A", to: "l1", label: "Phase2b⟨0, x⟩" },
        { op: "set", id: "l1", lines: ["sends", "counts"] },
        { op: "mark", id: "l1", state: "chosen" },
      ] },
    { say: "Then it tells the replicas, and nothing comes back to the leader.",
      do: [
        { op: "msg", from: "l1", to: "R", label: "chosen⟨0, x⟩" },
        { op: "set", id: "l1", lines: ["sends", "counts", "tells"] },
        { op: "mark", id: "R", state: "chosen" },
      ] },
  ],
};
export default scene;
