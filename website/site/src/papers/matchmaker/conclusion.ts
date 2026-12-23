// One complete reconfiguration of Matchmaker MultiPaxos (sections 4.2 to 4.5):
// the recap of the conclusion.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One complete reconfiguration",
  grid: [3, 3],
  actors: [
    { id: "a", kind: "acceptor", label: "Cold", at: [0, 0] },
    { id: "r", kind: "replica", label: "replicas", at: [1, 0] },
    { id: "b", kind: "acceptor", label: "Cnew", at: [2, 0], hidden: true },
    { id: "c", kind: "client", label: "clients", at: [0, 1] },
    { id: "p", kind: "leader", label: "leader", at: [1, 1] },
    { id: "m", kind: "matchmaker", label: "all 2f+1", at: [1, 2] },
  ],
  steps: [
    { say: "Our example: the writes go to the old acceptors in round `i`. The matchmakers are idle.",
      do: [{ op: "set", id: "m", lines: ["i: Cold"] }, { op: "msg", from: "c", to: "p", label: "write" }] },
    { do: [{ op: "msg", from: "p", to: "a", label: "Phase2A(i)" }] },
    { say: "Matchmaking is one round trip. The old acceptors take writes during this time.",
      do: [{ op: "show", id: "b" }, { op: "mark", id: "b", state: "new" }, { op: "msg", from: "p", to: "m", label: "MatchA(i+1, Cnew)" }, { op: "msg", from: "p", to: "a", label: "Phase2A(i)" }, { op: "set", id: "m", lines: ["i: Cold", "i+1: Cnew"] }] },
    { do: [{ op: "msg", from: "m", to: "p", label: "MatchB(i+1, {(i, Cold)})" }] },
    { say: "New writes go to the new acceptors immediately, with no Phase 1 for their slots.",
      do: [{ op: "msg", from: "c", to: "p", label: "write" }] },
    { do: [{ op: "msg", from: "p", to: "b", label: "Phase2A(i+1)" }] },
    { say: "At the same time, Phase 1 asks the old acceptors about the earlier slots that are possibly not chosen.",
      do: [{ op: "msg", from: "p", to: "a", label: "Phase1A(i+1)" }] },
    { do: [{ op: "msg", from: "a", to: "p", label: "Phase1B(i+1)" }] },
    { say: "Then the leader runs Phase 2 for these earlier slots on the new acceptors, until each one is chosen.",
      do: [{ op: "msg", from: "p", to: "b", label: "Phase2A(i+1), old slots" }] },
    { do: [{ op: "msg", from: "b", to: "p", label: "Phase2B(i+1)" }] },
    { say: "`f+1` replicas store the chosen slots. The leader tells this to a Phase 2 quorum of the new acceptors.",
      do: [{ op: "msg", from: "r", to: "p", label: "stored" }] },
    { do: [{ op: "msg", from: "p", to: "b", label: "chosen and stored" }] },
    { say: "Now the matchmakers can forget the old configuration.",
      do: [{ op: "msg", from: "p", to: "m", label: "GarbageA(i+1)" }, { op: "set", id: "m", lines: ["w = i+1", "i+1: Cnew"] }] },
    { say: "After `f+1` answers, the old acceptors can stop. No client waited.",
      do: [{ op: "msg", from: "m", to: "p", label: "GarbageB(i+1)" }, { op: "mark", id: "a", state: "retired" }] },
  ],
};
export default scene;
