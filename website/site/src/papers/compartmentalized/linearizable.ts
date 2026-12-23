// Figure 8 of the paper: (a) the execution, (b) the points in the middle of the
// bars, (c) the points of a linearization. The times are measured from the
// figure. The number of a pin is its place in the order.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "One execution, two choices of points",
  lanes: [
    { id: "c1", label: "client c1" },
    { id: "c2", label: "client c2" },
  ],
  marks: { wrong: "does not fit", chosen: "fits" },
  spans: [
    { id: "w0", lane: "c1", from: 0, to: 6, label: "w(0) → OK" },
    { id: "w1", lane: "c2", from: 3, to: 9, label: "w(1) → OK" },
    { id: "r", lane: "c1", from: 12, to: 15, label: "r() → 0", hidden: true },
  ],
  steps: [
    { say: "Figure 8 of the paper. The axis is real time, not logical time: client `c1` writes 0, client `c2` writes 1, and the two writes overlap." },
    { say: "After both responses, `c1` reads and gets 0.", do: [{ op: "show", id: "r" }] },
    { say: "Imagine that the system executes each request at one point in its bar. First choice: the middle of each write.",
      do: [{ op: "pin", id: "w0", at: 3, label: "1st: w(0)" }, { op: "pin", id: "w1", at: 6, label: "2nd: w(1)" }] },
    { say: "In the order `w(0)`, `w(1)`, `r()`, the read gives the latest value written, 1. The text of the paper names Figure 8a for these points, but the drawing has them in Figure 8b.",
      do: [{ op: "pin", id: "r", at: 13.5, label: "3rd: gives 1" }] },
    { say: "But `c1` got 0 in the real execution. This choice does not fit.",
      do: [{ op: "mark", id: "r", state: "wrong" }] },
    { say: "Second choice: move the points inside their bars. Now `w(1)` comes before `w(0)`.",
      do: [
        { op: "unpin", id: "w0", at: 3 },
        { op: "unpin", id: "w1", at: 6 },
        { op: "unpin", id: "r", at: 13.5 },
        { op: "mark", id: "r", state: "idle" },
        { op: "pin", id: "w1", at: 3.8, label: "1st: w(1)" },
        { op: "pin", id: "w0", at: 5.25, label: "2nd: w(0)" },
      ] },
    { say: "The read gives 0, as in the real execution. This choice fits, so it is a linearization.",
      do: [{ op: "pin", id: "r", at: 13.5, label: "3rd: gives 0" }, { op: "mark", id: "r", state: "chosen" }] },
  ],
};
export default scene;
