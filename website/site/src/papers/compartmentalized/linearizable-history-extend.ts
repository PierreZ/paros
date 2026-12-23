// Figure 14 of the paper: why a history must be extended. The two lower lanes
// are our drawing. The added response is after the end of the history.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "Why we add a response",
  lanes: [
    { id: "c1", label: "client c1" },
    { id: "c2", label: "client c2" },
    { id: "n", label: "in sequence, without the write", hidden: true },
    { id: "s", label: "in sequence, with the write", hidden: true },
  ],
  marks: { wrong: "not what c2 read", chosen: "fits the history" },
  spans: [
    { id: "w", lane: "c1", from: 0, open: true, label: "w(1)" },
    { id: "r", lane: "c2", from: 4, to: 8, label: "r() → 1" },
    { id: "n1", lane: "n", from: 4, to: 8, label: "r() → 0" },
    { id: "s1", lane: "s", from: 0, to: 4.5, label: "w(1) → OK" },
    { id: "s2", lane: "s", from: 6, to: 10.5, label: "r() → 1" },
  ],
  ticks: [{ at: 12, label: "the history ends" }],
  steps: [
    { say: "Figure 14 of the paper. The register starts at 0, `c1` has no response to `w(1)`, and `c2` reads 1." },
    { say: "`complete(H)` has only the read. Our reading: a read alone gives the first value, 0, so no legal sequential history has the response 1.",
      do: [{ op: "show", id: "n" }, { op: "mark", id: "n1", state: "wrong" }] },
    { say: "Now add the response `c1.OK` at the end. This longer history is `H'`.",
      do: [{ op: "close", id: "w", to: 13.5 }, { op: "pin", id: "w", at: 13.5, label: "OK, added" }] },
    { say: "The write counts now. The sequential history is the write, then the read of 1, and both conditions pass.",
      do: [{ op: "show", id: "s" }, { op: "mark", id: "s1", state: "chosen" }, { op: "mark", id: "s2", state: "chosen" }] },
  ],
};
export default scene;
