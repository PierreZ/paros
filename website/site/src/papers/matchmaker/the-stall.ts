// Section 4.4, Figure 6: a reconfiguration without Phase 1 bypassing.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three phases, and one write waits",
  grid: [3, 3],
  actors: [
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 0] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 0] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 0] },
    { id: "c", kind: "client", label: "c1", at: [0, 1] },
    { id: "p", kind: "leader", label: "p1", at: [1, 1] },
    { id: "m", kind: "matchmaker", label: "all three", at: [2, 1] },
    { id: "b1", kind: "acceptor", label: "b1", at: [0, 2] },
    { id: "b2", kind: "acceptor", label: "b2", at: [1, 2] },
    { id: "b3", kind: "acceptor", label: "b3", at: [2, 2] },
  ],
  groups: [
    { id: "Cold", title: "Cold, round i", members: ["a1", "a2", "a3"] },
    { id: "Cnew", title: "Cnew, round i+1", members: ["b1", "b2", "b3"] },
  ],
  steps: [
    { say: "This is Figure 6 of the paper: a move from `Cold` to `Cnew` without Phase 1 bypassing. The first phase is the matchmaking of round `i+1`.",
      do: [
        { op: "msg", from: "p", to: "m", label: "MatchA(i+1, Cnew)" },
        { op: "set", id: "p", lines: ["matchmaking"] },
        { op: "set", id: "m", lines: ["i: Cold", "i+1: Cnew"] },
      ] },
    { say: "Write 1 arrives during this phase. `Cold` knows nothing of the change, so the leader uses round `i` as usual.",
      do: [{ op: "msg", from: "c", to: "p", label: "write 1" }] },
    { do: [
      { op: "msg", from: "p", to: ["a2", "a3"], label: "Phase2A(i)" },
      { op: "set", id: "a2", lines: ["write 1"] },
      { op: "set", id: "a3", lines: ["write 1"] },
    ] },
    { do: [
      { op: "msg", from: "a2", to: "p", label: "Phase2B(i)" },
      { op: "msg", from: "a3", to: "p", label: "Phase2B(i)" },
    ] },
    { do: [{ op: "msg", from: "p", to: "c", label: "result 1" }, { op: "set", id: "c", lines: ["1 done"] }] },
    { say: "The matchmakers answer, and the matchmaking is complete.",
      do: [{ op: "msg", from: "m", to: "p", label: "MatchB(i+1, {(i, Cold)})" }] },
    { say: "The second phase is Phase 1 on `Cold`. Each acceptor that gets the message refuses round `i` from now on.",
      do: [
        { op: "msg", from: "p", to: ["a1", "a2"], label: "Phase1A(i+1)" },
        { op: "set", id: "p", lines: ["Phase 1"] },
        { op: "set", id: "a1", lines: ["refuses i"] },
        { op: "set", id: "a2", lines: ["write 1", "refuses i"] },
      ] },
    { say: "Write 2 arrives during Phase 1, and it waits. `Cold` refuses round `i`, and the leader may not use round `i+1` yet.",
      do: [
        { op: "msg", from: "c", to: "p", label: "write 2" },
        { op: "set", id: "p", lines: ["Phase 1", "2 waits"] },
        { op: "set", id: "c", lines: ["1 done", "2 waits"] },
      ] },
    { say: "When a Phase 1 quorum of `Cold` answers, the wait ends.",
      do: [
        { op: "msg", from: "a1", to: "p", label: "Phase1B(i+1)" },
        { op: "msg", from: "a2", to: "p", label: "Phase1B(i+1)" },
        { op: "set", id: "p", lines: ["Phase 2"] },
      ] },
    { say: "The third phase is Phase 2 on `Cnew`. Write 2 goes there now, and later writes do not wait.",
      do: [
        { op: "msg", from: "p", to: ["b1", "b2", "b3"], label: "Phase2A(i+1)" },
        { op: "set", id: "b1", lines: ["write 2"] },
        { op: "set", id: "b2", lines: ["write 2"] },
        { op: "set", id: "b3", lines: ["write 2"] },
      ] },
    { do: [
      { op: "msg", from: "b1", to: "p", label: "Phase2B(i+1)" },
      { op: "msg", from: "b2", to: "p", label: "Phase2B(i+1)" },
    ] },
    { do: [{ op: "msg", from: "p", to: "c", label: "result 2" }, { op: "set", id: "c", lines: ["1 done", "2 done"] }] },
  ],
};
export default scene;
