// H_wwr (Figure 8a of the paper) and H_wrw (Figure 12): equivalent, with a
// different happens-before relation.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "Two equivalent histories",
  lanes: [
    { id: "a1", label: "H_wwr: client c1" },
    { id: "a2", label: "H_wwr: client c2" },
    { id: "b1", label: "H_wrw: client c1" },
    { id: "b2", label: "H_wrw: client c2" },
  ],
  spans: [
    { id: "a1w", lane: "a1", from: 0, to: 6, label: "w(0) → OK" },
    { id: "a1r", lane: "a1", from: 12, to: 15, label: "r() → 0" },
    { id: "a2w", lane: "a2", from: 3, to: 9, label: "w(1) → OK" },
    { id: "b1w", lane: "b1", from: 0, to: 3, label: "w(0) → OK", hidden: true },
    { id: "b1r", lane: "b1", from: 6, to: 12, label: "r() → 0", hidden: true },
    { id: "b2w", lane: "b2", from: 9, to: 15, label: "w(1) → OK", hidden: true },
  ],
  steps: [
    { say: "The history `H_wwr` of the paper (Figure 8a): two writes, then a read." },
    { say: "The history `H_wrw` (Figure 12): `c2` starts its write after `c1` started its read.",
      do: [{ op: "show", id: ["b1w", "b1r", "b2w"] }] },
    { say: "Each client has the same events in the same order in both. So the two histories are equivalent." },
    { say: "In `H_wwr`, the write of `c2` ends before the read of `c1` starts. So the write happens before the read.",
      do: [{ op: "pin", id: "a2w", at: 9, label: "ends first" }, { op: "pin", id: "a1r", at: 12, label: "starts after" }] },
    { say: "In `H_wrw`, the same two operations overlap. Happens-before gives them no order.",
      do: [{ op: "pin", id: "b1r", at: 10.5, label: "overlap" }, { op: "pin", id: "b2w", at: 10.5, label: "overlap" }] },
  ],
};
export default scene;
