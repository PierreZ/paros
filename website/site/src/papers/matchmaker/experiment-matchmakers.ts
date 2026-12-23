// The experiment of section 7.3 (Figure 15): its events, with the times of its
// text. The change of the acceptors is a moment, drawn as a short span.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "timeline",
  title: "40 seconds with ten changes of the matchmakers",
  lanes: [{ id: "m", label: "matchmakers" }, { id: "a", label: "acceptors" }, { id: "w", label: "writes" }],
  spans: [
    { id: "steady", lane: "w", from: 0, to: 40, label: "steady" },
    { id: "ten", lane: "m", from: 10, to: 20, label: "a change each second", hidden: true },
    { id: "dead", lane: "m", from: 25, to: 30, label: "one failed", hidden: true },
    { id: "new", lane: "a", from: 35, to: 35, label: "a change", hidden: true },
  ],
  ticks: [{ at: 0, label: "0 s" }, { at: 10, label: "10 s" }, { at: 20, label: "20 s" }, { at: 25, label: "25 s" }, { at: 30, label: "30 s" }, { at: 35, label: "35 s" }],
  steps: [
    { say: "The run is 40 seconds. A write goes to the leader and to the acceptors, and to no matchmaker." },
    { say: "From second 10 to second 20, the leader changes the matchmakers once each second. It selects three random ones from a pool of six.",
      do: [{ op: "show", id: "ten" }] },
    { say: "For each change, the old set stops with `StopA()` and gives its state to the new set. The writes stay steady." },
    { say: "Second 25: a matchmaker fails. No write needs it.",
      do: [{ op: "show", id: "dead" }, { op: "mark", id: "dead", state: "down" }] },
    { say: "Second 30: a new set replaces the set with the failed matchmaker." },
    { say: "Second 35: the acceptors change. Now the leader needs the matchmakers, and the writes stay steady here too.",
      do: [{ op: "show", id: "new" }, { op: "mark", id: "new", state: "new" }] },
  ],
};
export default scene;
