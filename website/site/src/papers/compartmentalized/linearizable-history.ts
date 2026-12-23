// H_wwr (Figure 8a of the paper) and its linearization S_wwr (Figure 13, whose
// caption says S_wrw), drawn on one lane. The last lane is our example.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "A test with two conditions",
  lanes: [
    { id: "c1", label: "H_wwr: client c1" },
    { id: "c2", label: "H_wwr: client c2" },
    { id: "s", label: "a sequential history", hidden: true },
    { id: "t", label: "a different sequential history", hidden: true },
  ],
  marks: { chosen: "passes (a) and (b)", wrong: "breaks (b)" },
  spans: [
    { id: "w0", lane: "c1", from: 0, to: 6, label: "w(0) → OK" },
    { id: "r", lane: "c1", from: 12, to: 15, label: "r() → 0" },
    { id: "w1", lane: "c2", from: 3, to: 9, label: "w(1) → OK" },
    { id: "s1", lane: "s", from: 0, to: 4.6, label: "c2 w(1)" },
    { id: "s0", lane: "s", from: 5.2, to: 9.8, label: "c1 w(0)" },
    { id: "sr", lane: "s", from: 10.4, to: 15, label: "c1 r() → 0" },
    { id: "t0", lane: "t", from: 0, to: 4.6, label: "c1 w(0)" },
    { id: "tr", lane: "t", from: 5.2, to: 9.8, label: "c1 r() → 0" },
    { id: "t1", lane: "t", from: 10.4, to: 15, label: "c2 w(1)" },
  ],
  steps: [
    { say: "The history `H_wwr` of the paper: two writes that overlap, then a read of 0. No operation is pending, so we add no response." },
    { say: "Figure 13 of the paper, on one line: `S_wwr` does `w(1)`, then `w(0)`, then `r()`. The bars do not overlap.",
      do: [{ op: "show", id: "s" }] },
    { say: "Condition (a): `c1` has `w(0)`, `OK`, `r()`, 0 in both histories, and `c2` has `w(1)`, `OK` in both. So they are equivalent." },
    { say: "Condition (b): both writes end before the read starts. `S_wwr` puts both before the read, so it is a linearization.",
      do: [
        { op: "pin", id: "w0", at: 6, label: "before r()" },
        { op: "pin", id: "w1", at: 9, label: "before r()" },
        { op: "mark", id: "s1", state: "chosen" },
        { op: "mark", id: "s0", state: "chosen" },
        { op: "mark", id: "sr", state: "chosen" },
      ] },
    { say: "Our example of a wrong choice: `w(0)`, `r()`, `w(1)`. The read of 0 is right, and each client has the same events, so (a) passes.",
      do: [{ op: "show", id: "t" }] },
    { say: "But `w(1)` ended before the read started, and here it comes after the read. Condition (b) fails.",
      do: [{ op: "pin", id: "t1", at: 12.7, label: "after r()" }, { op: "mark", id: "t1", state: "wrong" }] },
  ],
};
export default scene;
