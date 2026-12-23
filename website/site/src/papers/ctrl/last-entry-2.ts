// Section 3.3.3, from "The above logic works": the cases of a checksum mismatch with one fsync.
import type { Cell, Op, Scene } from "../../papers";

const no: Cell = { label: "", state: "empty" };
const bad: Cell = { label: "e3", state: "faulty" };
const e = (c: Cell, d: Cell = no): Op => ({ op: "slots", id: "e", cells: [{ label: "e1" }, { label: "e2" }, c, d] });
const p = (c: Cell, d: Cell = no): Op => ({ op: "slots", id: "p", cells: [{ label: "p1" }, { label: "p2" }, c, d] });
const say = (...lines: string[]): Op => ({ op: "set", id: "s1", lines });
const p3: Cell = { label: "p3" };

const scene: Scene = {
  title: "Entry e3 has a bad checksum: each case",
  grid: [1, 3],
  actors: [
    { id: "e", kind: "log", label: "log entries", at: [0, 0] },
    { id: "s1", kind: "server", label: "S1", at: [0, 1] },
    { id: "p", kind: "log", label: "persist records", at: [0, 2] },
  ],
  steps: [
    { say: "Our example of section 3.3.3: `S1` restarts, and the checksum of `e3` does not match. First case: `p3` is absent.",
      do: [e(bad), p(no), say("p3 absent")] },
    { say: "The crash was before `t2`, the write of `p3`. `S1` discards `e3`.",
      do: [e(no), say("crash: discard e3")] },
    { say: "Second case: `p3` is present. A corruption after `t3` gives this disk.",
      do: [e(bad), p(p3), say("corruption after t3")] },
    { say: "A crash between `t2` and `t3` gives the same disk. `e3` covers more than one sector, and only a part of it was written when `p3` was.",
      do: [say("or crash", "between t2 and t3")] },
    { say: "Is there a later item? If `e4` or `p4` is present, the cause is a corruption.",
      do: [e(bad, { label: "e4" }), p(p3, { label: "p4" }), say("e4 or p4 present:", "corruption")] },
    { say: "`e3` is the last entry: nothing tells the two causes apart. `S1` cannot decide from its own disk.",
      do: [e(bad), p(p3), say("last entry:", "cannot decide")] },
    { say: "CLSTORE marks `e3` as corrupted, which is safe. The distributed recovery then fixes it or discards it, as the global commitment says.",
      do: [say("e3 corrupted:", "ask the other nodes")] },
  ],
};
export default scene;
