// Section 8, "SMART": the co-located roles of SMART against the separate roles
// of Matchmaker MultiPaxos.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Roles together, roles apart",
  grid: [3, 3],
  actors: [
    { id: "s1", kind: "replica", label: "old", at: [0, 0] },
    { id: "s2", kind: "replica", label: "new", at: [2, 0] },
    { id: "a", kind: "acceptor", label: "Cold", at: [0, 1] },
    { id: "p", kind: "leader", label: "leader", at: [1, 1] },
    { id: "b", kind: "acceptor", label: "Cnew", at: [2, 1] },
    { id: "r", kind: "replica", label: "replicas", at: [1, 2] },
  ],
  groups: [
    { id: "S", title: "SMART", members: ["s1", "s2"] },
    { id: "M", title: "Matchmaker MultiPaxos", members: ["a", "p", "b", "r"] },
  ],
  steps: [
    { say: "Our example: in SMART, each machine is an acceptor and also a replica. In Matchmaker MultiPaxos, the two roles can be on different machines.",
      do: [{ op: "set", id: "s1", lines: ["and acceptor", "log 0-999"] }, { op: "set", id: "s2", lines: ["and acceptor"] }, { op: "set", id: "a", lines: ["votes"] }, { op: "set", id: "r", lines: ["log 0-999"] }] },
    { say: "SMART: a new acceptor is a new replica too. So it must get the log.",
      do: [{ op: "mark", id: "s2", state: "new" }, { op: "msg", from: "s1", to: "s2", label: "log 0-999" }, { op: "set", id: "s2", lines: ["and acceptor", "log 0-999"] }] },
    { say: "The old machines wait until `f+1` replicas executed that prefix of the log and took a snapshot of it.",
      do: [{ op: "set", id: "s2", lines: ["and acceptor", "log 0-999", "snapshot"] }] },
    { do: [{ op: "msg", from: "s2", to: "s1", label: "snapshot taken" }, { op: "mark", id: "s1", state: "retired" }] },
    { say: "Matchmaker MultiPaxos: a new acceptor copies no state. It votes immediately after matchmaking.",
      do: [{ op: "mark", id: "b", state: "new" }, { op: "msg", from: "p", to: "b", label: "Phase2A, slot 1000" }, { op: "set", id: "b", lines: ["votes"] }] },
    { do: [{ op: "msg", from: "b", to: "p", label: "Phase2B" }] },
    { say: "For the prefix, garbage collection waits only until `f+1` replicas have stored it.",
      do: [{ op: "msg", from: "r", to: "p", label: "stored to 999" }] },
    { say: "The leader tells this to a Phase 2 quorum of the new acceptors.",
      do: [{ op: "msg", from: "p", to: "b", label: "stored" }] },
    { say: "Then the matchmakers, not drawn here, forget the old configuration. Only after `f+1` of them confirm it can the old acceptors stop.",
      do: [{ op: "mark", id: "a", state: "retired" }] },
  ],
};
export default scene;
