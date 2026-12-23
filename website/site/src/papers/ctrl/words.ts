// Section 2.2, first paragraph: the path of one command. The indexes and the
// two slow followers are our example.
import type { Scene } from "../../papers";

const done = [{ label: "1", state: "executed" as const }, { label: "2", state: "executed" as const }];
const old = [{ label: "1", state: "chosen" as const }, { label: "2", state: "chosen" as const }];
const c3 = { label: "3" };

const scene: Scene = {
  title: "One command, in the words of the paper",
  grid: [4, 3],
  actors: [
    { id: "c", kind: "client", label: "client", at: [1, 0] },
    { id: "s1", kind: "server", label: "S1", at: [1, 1] },
    { id: "s2", kind: "server", label: "S2", at: [0, 2] },
    { id: "s3", kind: "server", label: "S3", at: [1, 2] },
    { id: "s4", kind: "server", label: "S4", at: [2, 2] },
    { id: "s5", kind: "server", label: "S5", at: [3, 2] },
  ],
  steps: [
    { say: "Our example of section 2.2. `S1` is the leader, and the log of each node has entries at the indexes 1 and 2.",
      do: [
        { op: "set", id: "s1", lines: ["leader"] },
        { op: "slots", id: "s1", cells: done },
        { op: "slots", id: "s2", cells: old },
        { op: "slots", id: "s3", cells: old },
        { op: "slots", id: "s4", cells: old },
        { op: "slots", id: "s5", cells: old },
      ] },
    { say: "A client talks to one node only, the leader.",
      do: [{ op: "msg", from: "c", to: "s1", label: "command" }] },
    { say: "The leader first writes the command to its on-disk log, as the entry with index 3.",
      do: [{ op: "slots", id: "s1", cells: [...done, c3] }] },
    { say: "The leader replicates the entry to the followers. `S4` and `S5` are slow.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "entry 3" },
        { op: "msg", from: "s1", to: ["s4", "s5"], label: "entry 3", lost: true },
        { op: "slots", id: "s2", cells: [...old, c3] },
        { op: "slots", id: "s3", cells: [...old, c3] },
      ] },
    { say: "`S2` and `S3` answer when the entry is on their disks.",
      do: [{ op: "msg", from: "s2", to: "s1", label: "persisted" }, { op: "msg", from: "s3", to: "s1", label: "persisted" }] },
    { say: "Three of five nodes have persisted the entry, a majority. The leader applies it to its state machine after entries 1 and 2, in order.",
      do: [
        { op: "lit", set: "M", ids: ["s1", "s2", "s3"], title: "a majority persisted entry 3" },
        { op: "slots", id: "s1", cells: [...done, { label: "3", state: "executed" }] },
      ] },
    { say: "The leader returns the result to the client. The paper calls the command committed at this point; in Paxos it is chosen as soon as the majority persisted it.",
      do: [
        { op: "msg", from: "s1", to: "c", label: "result" },
        { op: "slots", id: "s2", cells: [...old, { label: "3", state: "chosen" }] },
        { op: "slots", id: "s3", cells: [...old, { label: "3", state: "chosen" }] },
      ] },
  ],
};
export default scene;
