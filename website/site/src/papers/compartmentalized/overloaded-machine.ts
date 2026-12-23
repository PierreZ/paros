// Section 1: the jobs of a Raft leader, and the partition split of Cosmos DB.
// "batch" and "ack" are plain words, not message names of the paper.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One full machine splits a partition",
  grid: [4, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [0, 0] },
    { id: "c2", kind: "client", label: "c2", at: [1, 0] },
    { id: "c3", kind: "client", label: "c3", at: [2, 0] },
    { id: "s1", kind: "leader", label: "s1", at: [1, 1] },
    { id: "s2", kind: "replica", label: "s2", at: [0, 2] },
    { id: "s3", kind: "replica", label: "s3", at: [1, 2] },
    { id: "t1", kind: "leader", label: "t1", at: [2, 1], hidden: true },
    { id: "t2", kind: "replica", label: "t2", at: [2, 2], hidden: true },
    { id: "t3", kind: "replica", label: "t3", at: [3, 2], hidden: true },
  ],
  groups: [
    { id: "P", title: "one partition", members: ["s1", "s2", "s3"] },
    { id: "P2", title: "partition 2", members: ["t1", "t2", "t3"], hidden: true },
  ],
  marks: { hot: "full" },
  steps: [
    { say: "A database keeps one partition of its data on three machines. The leader takes every command." },
    { say: "One command arrives. The leader is the batcher: it puts the command in a batch.",
      do: [
        { op: "msg", from: "c1", to: "s1", label: "x" },
        { op: "set", id: "s1", lines: ["1 batch"] },
      ] },
    { say: "The leader is also the sequencer and the broadcaster. It gives the batch a place in the log, and sends it to the other machines.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "batch" },
        { op: "set", id: "s1", lines: ["1 batch", "2 order", "3 send"] },
      ] },
    { do: [{ op: "msg", from: "s2", to: "s1", label: "ack" }, { op: "msg", from: "s3", to: "s1", label: "ack" }] },
    { say: "The leader is also a replica of the state machine: it executes the command. One machine has four jobs.",
      do: [
        { op: "msg", from: "s1", to: "c1", label: "result of x" },
        { op: "set", id: "s1", lines: ["1 batch", "2 order", "3 send", "4 execute"] },
      ] },
    { say: "More clients come. The leader is full, but the partition is still below its storage limit.",
      do: [
        { op: "msg", from: "c1", to: "s1", label: "w" },
        { op: "msg", from: "c2", to: "s1", label: "y" },
        { op: "msg", from: "c3", to: "s1", label: "z" },
        { op: "set", id: "s1", lines: ["disk: low"] },
        { op: "meter", id: "s1", value: 1, label: "full load" },
        { op: "mark", id: "s1", state: "hot" },
      ] },
    { say: "The database splits the partition, only to get more throughput. The split costs more resources.",
      do: [
        { op: "show", id: ["P2", "t1", "t2", "t3"] },
        { op: "title", id: "P", title: "partition 1" },
        { op: "mark", id: "P2", state: "new" },
        { op: "mark", id: "s1", state: "idle" },
        { op: "meter", id: "s1", value: 0.5, label: "less load" },
        { op: "set", id: "t1", lines: ["disk: low"] },
        { op: "meter", id: "t1", value: 0.5, label: "less load" },
      ] },
    { say: "Now a transaction needs both partitions. Cosmos DB gives strongly consistent transactions only inside one partition, so the split can hurt this application.",
      do: [
        { op: "msg", from: "c2", to: "s1", label: "write a" },
        { op: "msg", from: "c2", to: "t1", label: "write b" },
      ] },
  ],
};
export default scene;
