// The experiment of section 7.2 (Figure 13): its events, with the times of its
// text. "return" is the limit of the text: "within two seconds".
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "timeline",
  title: "20 seconds with a leader failure",
  lanes: [{ id: "l", label: "leader" }, { id: "w", label: "writes" }],
  spans: [
    { id: "p1", lane: "l", from: 0, to: 7, label: "p1 leads" },
    { id: "s", lane: "w", from: 0, to: 7, label: "steady" },
    { id: "none", lane: "l", from: 7, to: 12, label: "no leader", hidden: true },
    { id: "zero", lane: "w", from: 7, to: 12, label: "zero", hidden: true },
    { id: "p2", lane: "l", from: 12, to: 20, label: "p2 leads", hidden: true },
    { id: "back", lane: "w", from: 12, to: 14, label: "return", hidden: true },
    { id: "n", lane: "w", from: 14, to: 20, label: "normal", hidden: true },
  ],
  ticks: [{ at: 0, label: "0 s" }, { at: 7, label: "7 s" }, { at: 12, label: "12 s" }],
  steps: [
    { say: "Seconds 0 to 7: one leader, no failure and no reconfiguration. The latency and the throughput are steady." },
    { say: "Second 7: the leader fails. The throughput is zero, because no leader takes a write.",
      do: [{ op: "show", id: ["none", "zero"] }, { op: "mark", id: "none", state: "down" }] },
    { say: "Second 12: a new leader is elected. It runs the matchmaking, then Phase 1, and then the writes.",
      do: [{ op: "show", id: "p2" }] },
    { say: "The latency and the throughput are normal again within two seconds after the election.",
      do: [{ op: "show", id: "back" }] },
    { say: "The wait for the election was five seconds. The matchmaking was one round trip of the short part after it.",
      do: [{ op: "show", id: "n" }] },
  ],
};
export default scene;
