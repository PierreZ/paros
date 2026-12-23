// Section 3.3.3: the protocol with two fsync calls, and the one of CLSTORE with one.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "timeline",
  title: "Two appends of the same entry",
  lanes: [{ id: "o", label: "ordered" }, { id: "c", label: "CLSTORE" }],
  marks: { hot: "expensive", down: "crash can strike here" },
  spans: [
    { id: "o1", lane: "o", from: 0, to: 20, label: "write(e)" },
    { id: "o2", lane: "o", from: 20, to: 50, label: "fsync()" },
    { id: "o3", lane: "o", from: 50, to: 70, label: "write(p)" },
    { id: "o4", lane: "o", from: 70, to: 100, label: "fsync()" },
    { id: "c1", lane: "c", from: 0, to: 20, label: "t1: write(e)", hidden: true },
    { id: "c2", lane: "c", from: 20, to: 40, label: "t2: write(p)", hidden: true },
    { id: "c3", lane: "c", from: 40, to: 70, label: "t3: fsync()", hidden: true },
  ],
  steps: [
    { say: "The two protocols of section 3.3.3. The times are ours: the paper gives only the order." },
    { say: "The first `fsync` puts the entry before its persist record. It is an additional and expensive call in the critical path.",
      do: [{ op: "mark", id: "o2", state: "hot" }] },
    { say: "CLSTORE does not order the two writes. Only the last `fsync` remains, which durability needs.",
      do: [{ op: "show", id: ["c1", "c2", "c3"] }] },
    { say: "The cost: before `t3` completes, the file system can put `p` on the disk before all of `e`. A crash then leaves `p` complete and `e` partial.",
      do: [{ op: "mark", id: "c3", state: "down" }] },
  ],
};
export default scene;
