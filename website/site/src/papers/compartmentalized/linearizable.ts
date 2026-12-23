// Figure 8 of the paper: (a) the execution, (b) the points in the middle of the
// bars, (c) the points of a linearization. The times are measured from the
// figure; in (c) the two first points are a little apart, for the labels.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "One execution, two choices of points",
  lanes: [
    { id: "c1", label: "client c1" },
    { id: "c2", label: "client c2" },
    { id: "b", label: "first choice of points" },
    { id: "c", label: "second choice of points" },
  ],
  spans: [
    { id: "w0", lane: "c1", from: 0, to: 6, label: "w(0) → OK" },
    { id: "w1", lane: "c2", from: 3, to: 9, label: "w(1) → OK" },
    { id: "r", lane: "c1", from: 12, to: 15, label: "r() → 0", hidden: true },
    { id: "b0", lane: "b", from: 3, to: 3, label: "w(0)", hidden: true },
    { id: "b1", lane: "b", from: 6, to: 6, label: "w(1)", hidden: true },
    { id: "br", lane: "b", from: 13.5, to: 13.5, label: "r() → 1", hidden: true },
    { id: "d1", lane: "c", from: 3.4, to: 3.4, label: "w(1)", hidden: true },
    { id: "d0", lane: "c", from: 5.6, to: 5.6, label: "w(0)", hidden: true },
    { id: "dr", lane: "c", from: 13.5, to: 13.5, label: "r() → 0", hidden: true },
  ],
  steps: [
    { say: "Figure 8 of the paper. The axis is real time, not logical time: client `c1` writes 0, client `c2` writes 1, and the two writes overlap." },
    { say: "After both responses, `c1` reads and gets 0.", do: [{ op: "show", id: "r" }] },
    { say: "Imagine that the system executes each request at one point in its bar. First choice: the middle of each write.",
      do: [{ op: "show", id: ["b0", "b1"] }] },
    { say: "In the order `w(0)`, `w(1)`, `r()`, the read gives the latest value written, 1. The text of the paper names Figure 8a for these points, but the drawing has them in Figure 8b.",
      do: [{ op: "show", id: "br" }] },
    { say: "But `c1` got 0 in the real execution. This choice does not fit.",
      do: [{ op: "pin", id: "r", at: 13.5, label: "0, not 1" }] },
    { say: "Second choice: move the points inside their bars. Now `w(1)` comes before `w(0)`.",
      do: [{ op: "show", id: ["d1", "d0"] }] },
    { say: "The read gives 0, as in the real execution. This choice fits, so it is a linearization.",
      do: [{ op: "show", id: "dr" }] },
  ],
};
export default scene;
