// The history H_wwr (Figure 8a of the paper), H_pending (Figure 10) and the
// subhistories (Figure 11). The pins number the events of H_wwr. The two bars
// of c2 are never in one drawing.
import type { TimelineScene } from "../../papers";

const scene: TimelineScene = {
  kind: "timeline",
  title: "From a picture to a list of events",
  lanes: [
    { id: "c1", label: "client c1" },
    { id: "c2", label: "client c2" },
  ],
  spans: [
    { id: "w0", lane: "c1", from: 0, to: 6, label: "w(0)" },
    { id: "r", lane: "c1", from: 12, to: 15, label: "r()" },
    { id: "w1", lane: "c2", from: 3, to: 9, label: "w(1)" },
    { id: "wp", lane: "c2", from: 3, open: true, label: "w(1)", hidden: true },
  ],
  steps: [
    { say: "The execution of Figure 8a of the paper. Each bar starts with an invocation and ends with a response." },
    { say: "Read it from left to right. Event 1 is `c1.w(0)`, and event 2 is `c2.w(1)`.",
      do: [{ op: "pin", id: "w0", at: 0, label: "1" }, { op: "pin", id: "w1", at: 3, label: "2" }] },
    { say: "Events 3 and 4 are the two responses, `c1.OK` and `c2.OK`.",
      do: [{ op: "pin", id: "w0", at: 6, label: "3: OK" }, { op: "pin", id: "w1", at: 9, label: "4: OK" }] },
    { say: "Events 5 and 6 are `c1.r()` and its response `c1.0`. This list of six events is the history `H_wwr`.",
      do: [{ op: "pin", id: "r", at: 12, label: "5" }, { op: "pin", id: "r", at: 15, label: "6: 0" }] },
    { say: "An invocation with its response is one operation. So `H_wwr` has three operations: one for each bar." },
    { say: "The subhistory `H_wwr | c1` has only the events of `c1`: `c1.w(0); c1.OK; c1.r(); c1.0` (Figure 11).",
      do: [{ op: "hide", id: "w1" }] },
    { say: "The subhistory `H_wwr | c2` has only the events of `c2`: `c2.w(1); c2.OK`.",
      do: [{ op: "hide", id: ["w0", "r"] }, { op: "show", id: "w1" }] },
    { say: "A different history, `H_pending` (Figure 10): client `c2` gets no response. Its invocation is pending.",
      do: [{ op: "hide", id: "w1" }, { op: "show", id: ["w0", "r", "wp"] },
        { op: "unpin", id: "w0", at: 0 }, { op: "unpin", id: "w0", at: 6 }, { op: "unpin", id: "r", at: 12 }, { op: "unpin", id: "r", at: 15 }] },
    { say: "`complete(H_pending)` keeps only the operations that have a response: `c1.w(0); c1.OK; c1.r(); c1.0`.",
      do: [{ op: "hide", id: "wp" }] },
  ],
};
export default scene;
