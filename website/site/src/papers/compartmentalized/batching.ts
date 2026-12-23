// Figure 17 of the paper (f = 1), with one batch of three commands. Only the
// proxy leader of this batch is drawn. The meters count the messages that a
// machine handles, against the 11 of the busiest one; the counts are ours.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One batch of three commands",
  grid: [4, 4],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 1] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 1] },
    { id: "p1", kind: "leader", label: "p1", at: [3, 1] },
    { id: "l2", kind: "proxy-leader", label: "l2", at: [1, 2] },
    { id: "a1", kind: "acceptor", label: "a1", at: [2, 2] },
    { id: "a2", kind: "acceptor", label: "a2", at: [3, 2] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 3] },
    { id: "a4", kind: "acceptor", label: "a4", at: [3, 3] },
  ],
  steps: [
    { say: "Three clients each send one command to the leader. The leader receives three messages.",
      do: [
        { op: "msg", from: "c1", to: "p1", label: "x" },
        { op: "msg", from: "c2", to: "p1", label: "y" },
        { op: "msg", from: "c3", to: "p1", label: "z" },
        { op: "set", id: "p1", lines: ["x, y, z"] },
        { op: "meter", id: "p1", value: 3 / 11, label: "3 msgs" },
      ] },
    { say: "The leader puts the three commands into one batch. The batch gets one log entry.",
      do: [{ op: "set", id: "p1", lines: ["0:[x,y,z]"] }] },
    { say: "The leader sends one message for the full batch.",
      do: [
        { op: "msg", from: "p1", to: "l2", label: "Phase2a⟨0, [x,y,z]⟩" },
        { op: "meter", id: "p1", value: 4 / 11, label: "4 msgs" },
        { op: "meter", id: "l2", value: 1 / 11, label: "1 msg" },
      ] },
    { say: "The proxy leader sends the batch to one column of acceptors. Each acceptor receives one message.",
      do: [
        { op: "msg", from: "l2", to: ["a1", "a3"], label: "Phase2a⟨0, [x,y,z]⟩" },
        { op: "lit", set: "column", ids: ["a1", "a3"], title: "column 1" },
        { op: "meter", id: "a1", value: 1 / 11, label: "1 msg" },
        { op: "meter", id: "a3", value: 1 / 11, label: "1 msg" },
        { op: "meter", id: "l2", value: 3 / 11, label: "3 msgs" },
      ] },
    { say: "Each acceptor votes once. That is two messages for three commands.",
      do: [
        { op: "msg", from: "a1", to: "l2", label: "Phase2b⟨0, [x,y,z]⟩" },
        { op: "msg", from: "a3", to: "l2", label: "Phase2b⟨0, [x,y,z]⟩" },
        { op: "mark", id: "a1", state: "voted" },
        { op: "mark", id: "a3", state: "voted" },
        { op: "mark", id: "l2", state: "chosen" },
        { op: "meter", id: "a1", value: 2 / 11, label: "2 msgs" },
        { op: "meter", id: "a3", value: 2 / 11, label: "2 msgs" },
        { op: "meter", id: "l2", value: 5 / 11, label: "5 msgs" },
      ] },
    { say: "The proxy leader tells every replica. Each replica executes the batch in one step.",
      do: [
        { op: "msg", from: "l2", to: ["r1", "r2", "r3"], label: "chosen⟨0, [x,y,z]⟩" },
        { op: "meter", id: "l2", value: 8 / 11, label: "8 msgs" },
        { op: "set", id: "r1", lines: ["did x,y,z"] },
        { op: "set", id: "r2", lines: ["did x,y,z"] },
        { op: "meter", id: "r2", value: 1 / 11, label: "1 msg" },
        { op: "set", id: "r3", lines: ["did x,y,z"] },
      ] },
    { say: "Replica `r2` answers this batch. It must send one result to each client: `x'`, `y'` and `z'`.",
      do: [
        { op: "msg", from: "r2", to: "c1", label: "x'" },
        { op: "msg", from: "r2", to: "c2", label: "y'" },
        { op: "msg", from: "r2", to: "c3", label: "z'" },
        { op: "meter", id: "r2", value: 4 / 11, label: "4 msgs" },
      ] },
    { say: "Now make the batch larger, with 10 commands. The leader handles 11 messages, and replica `r2` also handles 11.",
      do: [
        { op: "set", id: "p1", lines: ["10 in", "1 out"] },
        { op: "set", id: "r2", lines: ["1 in", "10 out"] },
        { op: "meter", id: "p1", value: 1, label: "11 msgs" },
        { op: "meter", id: "r2", value: 1, label: "11 msgs" },
        { op: "mark", id: "p1", state: "hot" },
        { op: "mark", id: "r2", state: "hot" },
      ] },
    { say: "An acceptor still handles 2 messages for the batch, and the proxy leader 8. Their work grows with the number of batches, not of commands.",
      do: [
        { op: "set", id: "a1", lines: ["still"] },
        { op: "set", id: "a3", lines: ["still"] },
        { op: "set", id: "l2", lines: ["still"] },
      ] },
  ],
};
export default scene;
