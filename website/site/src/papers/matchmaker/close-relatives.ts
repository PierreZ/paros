// Section 8, "Fast Paxos Coordinated Recovery": the source of the knowledge of
// the leader. That clients send to the acceptors is from the Fast Paxos paper.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "What does the leader know about its own round?",
  grid: [3, 2],
  actors: [
    { id: "a", kind: "acceptor", label: "in i", at: [0, 0] },
    { id: "b", kind: "acceptor", label: "in i+1", at: [2, 0] },
    { id: "c", kind: "client", label: "clients", at: [0, 1] },
    { id: "p", kind: "leader", label: "leader", at: [2, 1] },
  ],
  steps: [
    { say: "Our example. In Matchmaker MultiPaxos, each command goes through the leader, and it gives slot 4 to `x`.",
      do: [{ op: "msg", from: "c", to: "p", label: "x" }, { op: "set", id: "p", lines: ["slot 4: x", "slot 5: empty"] }] },
    { say: "Phase 1 of round `i` found no vote in slot 5, and the leader proposed nothing there since. So it skips Phase 1 for this slot in round `i+1`.",
      do: [{ op: "msg", from: "p", to: "b", label: "Phase2A(i+1), slot 5: y" }, { op: "mark", id: "b", state: "voted" }] },
    { say: "Fast Paxos: the leader permits any value in round `i`.",
      do: [{ op: "mark", id: "b", state: "idle" }, { op: "set", id: "p", lines: ["round i: any"] }, { op: "msg", from: "p", to: "a", label: "Phase2A(i, any)" }] },
    { say: "The clients send their values directly to the acceptors. The leader does not know these values.",
      do: [{ op: "msg", from: "c", to: "a", label: "x and y" }, { op: "set", id: "a", lines: ["x in i", "y in i"] }, { op: "mark", id: "a", state: "voted" }, { op: "set", id: "p", lines: ["round i: ?"] }] },
    { say: "Only the votes tell the leader. They are the Phase 2 answers of round `i`.",
      do: [{ op: "msg", from: "a", to: "p", label: "Phase2B(i): x and y" }, { op: "set", id: "p", lines: ["round i: x, y"] }] },
    { say: "Coordinated recovery uses these answers in place of Phase 1 of round `i+1`.",
      do: [{ op: "msg", from: "p", to: "b", label: "Phase2A(i+1, x)" }, { op: "mark", id: "b", state: "voted" }] },
  ],
};
export default scene;
