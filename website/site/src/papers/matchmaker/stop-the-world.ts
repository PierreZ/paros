// Section 8, "Viewstamped Replication (VR)": one method, stop the world, on
// the acceptors and then on the matchmakers. The messages of the first half
// have no name in the paper.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Stop the world: who waits?",
  grid: [3, 3],
  actors: [
    { id: "o", kind: "acceptor", label: "Cold", at: [0, 0] },
    { id: "n", kind: "acceptor", label: "Cnew", at: [2, 0] },
    { id: "c", kind: "client", label: "client", at: [0, 1] },
    { id: "p", kind: "leader", label: "leader", at: [1, 1] },
    { id: "m", kind: "matchmaker", label: "Mold", at: [0, 2] },
    { id: "q", kind: "matchmaker", label: "Mnew", at: [2, 2] },
  ],
  steps: [
    { say: "Stop the world on the acceptors: the old set stops first.",
      do: [{ op: "set", id: "o", lines: ["in use"] }, { op: "set", id: "m", lines: ["in use"] }, { op: "msg", from: "p", to: "o", label: "stop" }] },
    { say: "A client writes. No set can take the write, so it waits.",
      do: [{ op: "mark", id: "o", state: "retired" }, { op: "set", id: "o", lines: ["stopped"] }, { op: "msg", from: "c", to: "p", label: "write 1" }, { op: "set", id: "p", lines: ["write 1 waits"] }] },
    { say: "The state goes to the new set.",
      do: [{ op: "msg", from: "o", to: "p", label: "state" }] },
    { do: [{ op: "msg", from: "p", to: "n", label: "state" }, { op: "mark", id: "n", state: "new" }, { op: "set", id: "n", lines: ["in use"] }] },
    { say: "The new set starts. Only now does the write continue.",
      do: [{ op: "msg", from: "p", to: "n", label: "write 1" }, { op: "set", id: "p", lines: [] }] },
    { say: "Now the same method on the matchmakers. The old set stops.",
      do: [{ op: "msg", from: "p", to: "m", label: "StopA()" }, { op: "mark", id: "m", state: "retired" }, { op: "set", id: "m", lines: ["stopped"] }] },
    { say: "A client writes. The write does not need a matchmaker, so it does not wait.",
      do: [{ op: "msg", from: "c", to: "p", label: "write 2" }] },
    { do: [{ op: "msg", from: "p", to: "n", label: "write 2" }] },
    { say: "The state goes to the new matchmakers, and they start. No client waited.",
      do: [{ op: "msg", from: "m", to: "p", label: "StopB(L, w)" }] },
    { do: [{ op: "msg", from: "p", to: "q", label: "L, w" }, { op: "mark", id: "q", state: "new" }, { op: "set", id: "q", lines: ["in use"] }] },
  ],
};
export default scene;
