// Section 8, "Cheap Paxos", with f = 1. How the set changes is horizontal
// reconfiguration, as the paper says.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Cheap Paxos: f+1 main acceptors, f auxiliary",
  grid: [3, 2],
  actors: [
    { id: "p", kind: "leader", label: "leader", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "main a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "main a2", at: [1, 1] },
    { id: "x", kind: "acceptor", label: "auxiliary x", at: [2, 1] },
  ],
  steps: [
    { say: "Our example with `f = 1`: with no failure, the leader contacts only the `f+1` main acceptors. The auxiliary acceptor does no work.",
      do: [{ op: "msg", from: "p", to: ["a1", "a2"], label: "Phase2A" }] },
    { do: [{ op: "msg", from: "a1", to: "p", label: "Phase2B" }, { op: "msg", from: "a2", to: "p", label: "Phase2B" }, { op: "mark", id: "a1", state: "quorum" }, { op: "mark", id: "a2", state: "quorum" }] },
    { say: "A main acceptor fails.",
      do: [{ op: "mark", id: "a2", state: "down" }, { op: "mark", id: "a1", state: "idle" }] },
    { say: "Now the auxiliary acceptor helps to choose a new set of main acceptors in the log. This is a horizontal reconfiguration.",
      do: [{ op: "msg", from: "p", to: ["a1", "x"], label: "Phase2A(new set)" }] },
    { do: [{ op: "msg", from: "a1", to: "p", label: "Phase2B" }, { op: "msg", from: "x", to: "p", label: "Phase2B" }, { op: "mark", id: "a1", state: "quorum" }, { op: "mark", id: "x", state: "quorum" }] },
  ],
};
export default scene;
