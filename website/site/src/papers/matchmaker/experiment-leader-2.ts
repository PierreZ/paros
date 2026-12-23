// The leader change of section 7.2, message by message. The paper does not say
// which acceptors the new leader selects: the drawing keeps one set.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The change from p1 to p2",
  grid: [3, 3],
  actors: [
    { id: "c", kind: "client", label: "clients", at: [0, 0] },
    { id: "p1", kind: "proposer", label: "p1", at: [0, 1] },
    { id: "p2", kind: "proposer", label: "p2", at: [2, 1] },
    { id: "a", kind: "acceptor", label: "C", at: [0, 2] },
    { id: "m", kind: "matchmaker", label: "all three", at: [2, 2] },
  ],
  steps: [
    { say: "Our example of the messages: `p1` leads round 0, and the writes are steady. The paper does not say which acceptors the new leader selects.",
      do: [{ op: "set", id: "p1", lines: ["leads round 0"] }, { op: "set", id: "m", lines: ["0: C"] }, { op: "msg", from: "c", to: "p1", label: "write" }] },
    { do: [{ op: "msg", from: "p1", to: "a", label: "Phase2A(0)" }] },
    { say: "The leader fails, and no write can continue.",
      do: [{ op: "mark", id: "p1", state: "down" }, { op: "set", id: "p1", lines: ["failed"] }] },
    { say: "Five seconds later, `p2` is elected. Matchmaking comes first, and it is one round trip.",
      do: [{ op: "mark", id: "p2", state: "new" }, { op: "set", id: "p2", lines: ["round 1"] }] },
    { do: [{ op: "msg", from: "p2", to: "m", label: "MatchA(1, C)" }, { op: "set", id: "m", lines: ["0: C", "1: C"] }] },
    { do: [{ op: "msg", from: "m", to: "p2", label: "MatchB(1, {(0, C)})" }] },
    { say: "Then the new leader runs Phase 1. Each Multi-Paxos leader must do this.",
      do: [{ op: "msg", from: "p2", to: "a", label: "Phase1A(1)" }] },
    { do: [{ op: "msg", from: "a", to: "p2", label: "Phase1B(1)" }, { op: "set", id: "p2", lines: ["leads round 1"] }] },
    { say: "The writes start again, and they are normal within two seconds after the election.",
      do: [{ op: "msg", from: "c", to: "p2", label: "write" }] },
    { do: [{ op: "msg", from: "p2", to: "a", label: "Phase2A(1)" }] },
  ],
};
export default scene;
