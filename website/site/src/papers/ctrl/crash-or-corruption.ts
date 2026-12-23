// Section 3.3.3, first four paragraphs: the persist record, with the entry
// ordered before it (write, fsync, write, fsync).
import type { Cell, Op, Scene } from "../../papers";

const no: Cell = { label: "", state: "empty" };
const bad = (label: string): Cell => ({ label, state: "faulty" });
const e = (c: Cell): Op => ({ op: "slots", id: "e", cells: [{ label: "e1" }, { label: "e2" }, c] });
const p = (c: Cell): Op => ({ op: "slots", id: "p", cells: [{ label: "p1" }, { label: "p2" }, c] });

const scene: Scene = {
  title: "The persist record tells the two causes apart",
  grid: [1, 3],
  marks: { chosen: "entry acknowledged" },
  actors: [
    { id: "e", kind: "log", label: "log entries", at: [0, 0] },
    { id: "s1", kind: "server", label: "S1", at: [0, 1] },
    { id: "p", kind: "log", label: "persist records", at: [0, 2] },
  ],
  steps: [
    { say: "Our example of section 3.3.3: `S1` appends entry `e3`. In this first protocol the entry is on the disk before its persist record `p3`.",
      do: [e(no), p(no), { op: "set", id: "s1", lines: ["append e3"] }] },
    { say: "`write(e3)`, then `fsync()`: the entry is on the disk.",
      do: [{ op: "msg", from: "s1", to: "e", label: "write(e3), fsync()" }, e({ label: "e3" })] },
    { say: "`write(p3)`, then `fsync()`: the append is complete. Only now does `S1` acknowledge the entry.",
      do: [{ op: "msg", from: "s1", to: "p", label: "write(p3), fsync()" }, p({ label: "p3" }), { op: "mark", id: "s1", state: "chosen" }] },
    { say: "First cause, a crash. Go back to the append: `S1` stops in the middle of `write(e3)`, so a part of the entry is on the disk and there is no `p3`.",
      do: [{ op: "mark", id: "s1", state: "down" }, { op: "set", id: "s1", lines: [] }, e(bad("e3")), p(no)] },
    { say: "`S1` restarts, and the checksum of `e3` does not match. `p3` is absent, so it was a crash.",
      do: [{ op: "mark", id: "s1", state: "idle" }, { op: "set", id: "s1", lines: ["p3 absent: crash"] }] },
    { say: "`S1` discards `e3`. This is safe, because `S1` acknowledged it to no other party.",
      do: [e(no), { op: "set", id: "s1", lines: ["e3 discarded"] }] },
    { say: "Second cause, a corruption: the append is complete and acknowledged. Later the disk corrupts `e3`.",
      do: [e(bad("e3")), p({ label: "p3" }), { op: "mark", id: "s1", state: "chosen" }, { op: "set", id: "s1", lines: [] }] },
    { say: "The checksum does not match, and `p3` is present. It was a corruption, so `S1` must not discard `e3`: the entry can be committed.",
      do: [{ op: "set", id: "s1", lines: ["p3 present: corruption"] }] },
    { say: "Both `e3` and `p3` are corrupted. `p3` is so small that its write is atomic, so no crash can do this: it was a corruption.",
      do: [p(bad("p3")), { op: "set", id: "s1", lines: ["p3 corrupted: corruption"] }] },
  ],
};
export default scene;
