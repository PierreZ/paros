// Figure 15 of the paper, the history G, with its times measured from the
// figure. An open bar has no response. The added responses are after the end of G.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "The history G",
  lanes: [1, 2, 3, 4, 5].map((n) => ({ id: `c${n}`, label: `client c${n}` })),
  spans: [
    { id: "w0", lane: "c1", from: 0, open: true, label: "w0" },
    { id: "w1", lane: "c2", from: 4, to: 8, label: "w1" },
    { id: "w2", lane: "c2", from: 12, open: true, label: "w2" },
    { id: "r2", lane: "c3", from: 10, to: 14, label: "r2" },
    { id: "w4", lane: "c3", from: 16, open: true, label: "w4" },
    { id: "s2", lane: "c4", from: 16, to: 20, label: "r2" },
    { id: "wq", lane: "c4", from: 24, open: true, label: "w?" },
    { id: "rq", lane: "c5", from: 8, open: true, label: "r?" },
  ],
  marks: { new: "response added" },
  ticks: [{ at: 28, label: "G ends here" }],
  marks: { new: "response added" },
  steps: [
    { say: "The history `G` of Figure 15 of the paper. A bar with an open right end has no response: the operation is pending." },
    { say: "The number is a log index: `w1` is the write that is chosen in log entry 1. A read `r2` reads from entry 2." },
    { say: "The pending write `w?` is chosen in no particular entry, and `r?` is a pending read." },
    { say: "Remove the pending operations. Then `complete(G)` has the write `w1` and two reads `r2`.",
      do: [{ op: "hide", id: ["w0", "w2", "w4", "wq", "rq"] }] },
    { say: "The largest index that they wrote or read is 2. So `k = 2`.",
      do: [{ op: "pin", id: "r2", at: 12, label: "index 2" }, { op: "pin", id: "s2", at: 18, label: "index 2" }, { op: "pin", id: "w1", at: 6, label: "index 1" }] },
    { say: "`G` has a write at each index 0, 1 and 2. Two of them are pending: `w0` and `w2`.",
      do: [{ op: "show", id: ["w0", "w2"] }] },
    { say: "Add a response to `w0` and to `w2` at the end. This longer history is `G'`.",
      do: [
        { op: "close", id: "w0", to: 30 },
        { op: "close", id: "w2", to: 30 },
        { op: "mark", id: "w0", state: "new" },
        { op: "mark", id: "w2", state: "new" },
      ] },
    { say: "The operations `w4`, `w?` and `r?` stay pending. We cannot complete `w4`, because there is no `w3`.",
      do: [{ op: "show", id: ["w4", "wq", "rq"] }] },
    { say: "So `complete(G')` has five operations: the writes `w0`, `w1`, `w2` and the two reads `r2`.",
      do: [{ op: "hide", id: ["w4", "wq", "rq"] }] },
  ],
};
export default scene;
