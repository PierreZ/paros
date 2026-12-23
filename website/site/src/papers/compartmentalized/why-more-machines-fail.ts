// Section 2.4: three tries to add machines to MultiPaxos (f = 1). The number
// at p1 is the messages that the leader sends and receives for one command.
// The number at an acceptor is its share of the commands, spread evenly.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three tries to add machines",
  grid: [5, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [2, 0] },
    { id: "r2", kind: "replica", label: "r2", at: [3, 0] },
    { id: "r3", kind: "replica", label: "r3", at: [4, 0], hidden: true },
    { id: "p2", kind: "proposer", label: "p2", at: [0, 1] },
    { id: "p1", kind: "leader", label: "p1", at: [2, 1] },
    { id: "p3", kind: "proposer", label: "p3", at: [4, 1], hidden: true },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 2] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 2], hidden: true },
    { id: "a5", kind: "acceptor", label: "a5", at: [4, 2], hidden: true },
  ],
  groups: [
    { id: "M2", title: "majority: 2 of 3", members: ["a1", "a2"], hidden: true },
    { id: "M3", title: "majority: 3 of 5", members: ["a1", "a2", "a3"], hidden: true },
  ],
  steps: [
    { say: "The base, with `f = 1`. We count each message that the leader receives or sends for one command.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "x" },
        { op: "set", id: "p1", lines: ["1 msg"] },
      ] },
    { do: [
        { op: "msg", from: "p1", to: ["a1", "a2"], label: "Phase2a⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["3 msgs"] },
      ] },
    { do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2b⟨0, x⟩" },
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨0, x⟩" },
        { op: "set", id: "p1", lines: ["5 msgs"] },
      ] },
    // v2: meter (p1)
    { say: "The leader handles `1 + 2 + 2 + 2 = 7` messages. On average, each acceptor votes for 2 of 3 commands.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨0, x⟩" },
        { op: "show", id: "M2" },
        { op: "mark", id: "M2", state: "quorum" },
        { op: "set", id: "p1", lines: ["7 msgs"] },
        { op: "set", id: "a1", lines: ["2 of 3"] },
        { op: "set", id: "a2", lines: ["2 of 3"] },
        { op: "set", id: "a3", lines: ["2 of 3"] },
      ] },
    { say: "Try 1: add a proposer. The client still sends to the leader, so `p3` is idle and the leader still handles 7 messages.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "y" },
        { op: "hide", id: "M2" },
        { op: "show", id: "p3" },
        { op: "mark", id: "p3", state: "new" },
        { op: "set", id: "p2", lines: ["idle"] },
        { op: "set", id: "p3", lines: ["idle"] },
      ] },
    { say: "Try 2: go to five acceptors. A majority is now 3, not 2.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "z" },
        { op: "hide", id: "p3" },
        { op: "show", id: ["a4", "a5"] },
        { op: "mark", id: "a4", state: "new" },
        { op: "mark", id: "a5", state: "new" },
        { op: "set", id: "p1", lines: ["1 msg"] },
        { op: "set", id: "a1", lines: [] },
        { op: "set", id: "a2", lines: [] },
        { op: "set", id: "a3", lines: [] },
      ] },
    { do: [
        { op: "msg", from: "p1", to: ["a1", "a2", "a3"], label: "Phase2a⟨2, z⟩" },
        { op: "set", id: "p1", lines: ["4 msgs"] },
      ] },
    { do: [
        { op: "msg", from: "a1", to: "p1", label: "Phase2b⟨2, z⟩" },
        { op: "msg", from: "a2", to: "p1", label: "Phase2b⟨2, z⟩" },
        { op: "msg", from: "a3", to: "p1", label: "Phase2b⟨2, z⟩" },
        { op: "set", id: "p1", lines: ["7 msgs"] },
      ] },
    // v2: hot (p1)
    { say: "Now the leader handles `1 + 3 + 3 + 2 = 9` messages: more work, not less. And each acceptor still votes for 3 of 5 commands.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2"], label: "chosen⟨2, z⟩" },
        { op: "show", id: "M3" },
        { op: "mark", id: "M3", state: "quorum" },
        { op: "set", id: "p1", lines: ["9 msgs"] },
        { op: "set", id: "a1", lines: ["3 of 5"] },
        { op: "set", id: "a2", lines: ["3 of 5"] },
        { op: "set", id: "a3", lines: ["3 of 5"] },
        { op: "set", id: "a4", lines: ["3 of 5"] },
        { op: "set", id: "a5", lines: ["3 of 5"] },
      ] },
    { say: "Try 3: go back to three acceptors, but use three replicas. The votes cost the same as in the base.",
      do: [
        { op: "hide", id: ["M3", "a4", "a5"] },
        { op: "show", id: "r3" },
        { op: "mark", id: "r3", state: "new" },
        { op: "set", id: "p1", lines: ["5 msgs"] },
        { op: "set", id: "a1", lines: ["2 of 3"] },
        { op: "set", id: "a2", lines: ["2 of 3"] },
        { op: "set", id: "a3", lines: ["2 of 3"] },
      ] },
    { say: "But the leader tells every replica, so it handles `1 + 2 + 2 + 3 = 8` messages.",
      do: [
        { op: "msg", from: "p1", to: ["r1", "r2", "r3"], label: "chosen⟨3, v⟩" },
        { op: "set", id: "p1", lines: ["8 msgs"] },
      ] },
    { say: "Each replica still runs every command. More replicas do not share this work.",
      do: [
        { op: "set", id: "r1", lines: ["ran all"] },
        { op: "set", id: "r2", lines: ["ran all"] },
        { op: "set", id: "r3", lines: ["ran all"] },
      ] },
    // v2: hot (p1)
    { say: "Three tries: 7, 9 and 8 messages at the leader. It never gets less work.",
      do: [{ op: "set", id: "p1", lines: ["7, 9, 8"] }] },
  ],
};
export default scene;
