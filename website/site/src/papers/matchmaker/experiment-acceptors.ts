// The experiment of section 7.1 (Figure 9): its events, with the times of its
// text. The lengths of the two short spans of the writes are the limits that
// the text gives ("within two seconds").
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "timeline",
  title: "35 seconds with ten changes and a failure",
  lanes: [{ id: "a", label: "acceptors" }, { id: "w", label: "writes" }],
  spans: [
    { id: "steady", lane: "w", from: 0, to: 25, label: "steady" },
    { id: "ten", lane: "a", from: 10, to: 20, label: "a change each second", hidden: true },
    { id: "dead", lane: "a", from: 25, to: 30, label: "one failed", hidden: true },
    { id: "slow", lane: "w", from: 25, to: 30, label: "slower", hidden: true },
    { id: "back", lane: "w", from: 30, to: 32, label: "return", hidden: true },
    { id: "again", lane: "w", from: 32, to: 35, label: "normal", hidden: true },
  ],
  ticks: [{ at: 10, label: "10 s" }, { at: 20, label: "20 s" }, { at: 25, label: "25 s" }, { at: 30, label: "30 s" }],
  steps: [
    { say: "The experiment of Figure 9 is 35 seconds. Until second 25, the latency and the throughput of the writes are steady." },
    { say: "But from second 10 to second 20, the leader changes the acceptors once each second. It selects three random ones from a pool of six.",
      do: [{ op: "show", id: "ten" }] },
    { say: "After each change, the new acceptors take writes within one millisecond. The old ones are garbage collected within five." },
    { say: "Second 25: one acceptor fails. The leader does not replace it for five seconds.",
      do: [{ op: "show", id: "dead" }, { op: "mark", id: "dead", state: "down" }] },
    { say: "The leader sends each write to a random Phase 2 quorum, two of the three acceptors. Some of these quorums contain the dead acceptor, so the writes are slower.",
      do: [{ op: "show", id: "slow" }] },
    { say: "Second 30: the leader replaces the failed acceptor. The latency and the throughput are normal again within two seconds.",
      do: [{ op: "show", id: "back" }] },
    { say: "Ten changes had little effect on the writes, and one failed acceptor had a large one.",
      do: [{ op: "show", id: "again" }] },
  ],
};
export default scene;
