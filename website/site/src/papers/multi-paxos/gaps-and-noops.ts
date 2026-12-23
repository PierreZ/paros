// Paxos Made Simple, section 3, paragraphs 7 to 9: the example with commands 1 to
// 134, 138 and 139. An acceptor shows only the instances that the step is about.
// History: with number 1, 135=a reached a1 only, 140=f reached a2 only, 136 and 137
// reached nobody, and 138 and 139 were chosen.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "The new leader fills the gap",
  marks: { quorum: "majority" },
  grid: [3, 2],
  actors: [
    { id: "c", kind: "client", label: "client", at: [0, 0] },
    { id: "B", kind: "leader", label: "B", at: [1, 0] },
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "`A` stopped as a leader, and server `B` is the new leader. `B` executed commands 1 to 134, and it also knows commands 138 and 139.",
      do: [
        { op: "set", id: "a1", lines: ["promised 1", "135=a (1)"] },
        { op: "set", id: "a2", lines: ["promised 1", "140=f (1)"] },
        { op: "set", id: "a3", lines: ["promised 1"] },
        { op: "set", id: "B", lines: ["number 2", "executed 1-134"] },
        { op: "slots", id: "B", cells: [{ label: "135", state: "hole" }, { label: "136", state: "hole" }, { label: "137", state: "hole" }, { label: "138 d", state: "chosen" }, { label: "139 e", state: "chosen" }, { label: "140", state: "empty" }, { label: "141", state: "empty" }] },
      ] },
    { say: "`B` runs Phase 1 for each instance that it does not know. These are 135 to 137, and all the instances after 139.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "prepare 2, inst 135-137, 140+" },
        { op: "set", id: "a1", lines: ["promised 2", "135=a (1)"] },
        { op: "set", id: "a2", lines: ["promised 2", "140=f (1)"] },
        { op: "set", id: "a3", lines: ["promised 2"] },
      ] },
    { say: "Acceptor `a1` reports `a` in 135, and acceptor `a2` reports `f` in 140. No acceptor reports 136, 137, or an instance after 140.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "promise 2: 135=a (1)" },
        { op: "msg", from: "a2", to: "B", label: "promise 2: 140=f (1)" },
        { op: "msg", from: "a3", to: "B", label: "promise 2: none" },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
      ] },
    { say: "Two values are forced: `a` in 135 and `f` in 140. The other instances of the request are free.",
      do: [
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "mark", id: "a3", state: "idle" },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "pending" }, { label: "136", state: "hole" }, { label: "137", state: "hole" }, { label: "138 d", state: "chosen" }, { label: "139 e", state: "chosen" }, { label: "140 f", state: "pending" }, { label: "141", state: "empty" }] },
      ] },
    { say: "`B` runs Phase 2 for instances 135 and 140 with these values.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "accept 2, 135=a, 140=f" },
        { op: "set", id: "a1", lines: ["promised 2", "135=a (2)", "140=f (2)"] },
        { op: "set", id: "a2", lines: ["promised 2", "135=a (2)", "140=f (2)"] },
        { op: "set", id: "a3", lines: ["promised 2", "135=a (2)", "140=f (2)"] },
      ] },
    { say: "Acceptors `a1` and `a3` are a majority. Commands 135 and 140 are chosen.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "accepted 2, inst 135, 140" },
        { op: "msg", from: "a3", to: "B", label: "accepted 2, inst 135, 140" },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "chosen" }, { label: "136", state: "hole" }, { label: "137", state: "hole" }, { label: "138 d", state: "chosen" }, { label: "139 e", state: "chosen" }, { label: "140 f", state: "chosen" }, { label: "141", state: "empty" }] },
      ] },
    { say: "`B` executes command 135 (»). It knows 138, 139 and 140, but it cannot execute them before 136 and 137.",
      do: [
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a3", state: "idle" },
        { op: "set", id: "B", lines: ["number 2", "executed 1-135"] },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "executed" }, { label: "136", state: "hole" }, { label: "137", state: "hole" }, { label: "138 d", state: "chosen" }, { label: "139 e", state: "chosen" }, { label: "140 f", state: "chosen" }, { label: "141", state: "empty" }] },
      ] },
    { say: "`B` does not wait for two commands of clients. It proposes a no-op in 136 and in 137.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "accept 2, 136=noop, 137=noop" },
        { op: "set", id: "a1", lines: ["promised 2", "136=noop (2)", "137=noop (2)"] },
        { op: "set", id: "a2", lines: ["promised 2", "136=noop (2)", "137=noop (2)"] },
        { op: "set", id: "a3", lines: ["promised 2", "136=noop (2)", "137=noop (2)"] },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "executed" }, { label: "136 noop", state: "pending" }, { label: "137 noop", state: "pending" }, { label: "138 d", state: "chosen" }, { label: "139 e", state: "chosen" }, { label: "140 f", state: "chosen" }, { label: "141", state: "empty" }] },
      ] },
    { say: "Acceptors `a2` and `a3` are a majority. The two no-ops are chosen, and the gap is closed.",
      do: [
        { op: "msg", from: "a2", to: "B", label: "accepted 2, inst 136, 137" },
        { op: "msg", from: "a3", to: "B", label: "accepted 2, inst 136, 137" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "executed" }, { label: "136 noop", state: "chosen" }, { label: "137 noop", state: "chosen" }, { label: "138 d", state: "chosen" }, { label: "139 e", state: "chosen" }, { label: "140 f", state: "chosen" }, { label: "141", state: "empty" }] },
      ] },
    { say: "`B` executes 136 to 140 in order. The no-ops change nothing in the state.",
      do: [
        { op: "mark", id: "a2", state: "idle" },
        { op: "mark", id: "a3", state: "idle" },
        { op: "set", id: "B", lines: ["number 2", "executed 1-140"] },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "executed" }, { label: "136 noop", state: "executed" }, { label: "137 noop", state: "executed" }, { label: "138 d", state: "executed" }, { label: "139 e", state: "executed" }, { label: "140 f", state: "executed" }, { label: "141", state: "empty" }] },
      ] },
    { say: "A client sends command `g`. The next free instance is 141.",
      do: [
        { op: "msg", from: "c", to: "B", label: "g" },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "executed" }, { label: "136 noop", state: "executed" }, { label: "137 noop", state: "executed" }, { label: "138 d", state: "executed" }, { label: "139 e", state: "executed" }, { label: "140 f", state: "executed" }, { label: "141 g", state: "pending" }] },
      ] },
    { say: "Phase 1 is already done for 141, so `B` goes directly to Phase 2.",
      do: [
        { op: "msg", from: "B", to: ["a1", "a2", "a3"], label: "accept 2, 141=g" },
        { op: "set", id: "a1", lines: ["promised 2", "141=g (2)"] },
        { op: "set", id: "a2", lines: ["promised 2", "141=g (2)"] },
        { op: "set", id: "a3", lines: ["promised 2", "141=g (2)"] },
      ] },
    { say: "Command `g` is chosen as command 141. The next command of a client gets instance 142.",
      do: [
        { op: "msg", from: "a1", to: "B", label: "accepted 2, inst 141" },
        { op: "msg", from: "a2", to: "B", label: "accepted 2, inst 141" },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "slots", id: "B", cells: [{ label: "135 a", state: "executed" }, { label: "136 noop", state: "executed" }, { label: "137 noop", state: "executed" }, { label: "138 d", state: "executed" }, { label: "139 e", state: "executed" }, { label: "140 f", state: "executed" }, { label: "141 g", state: "chosen" }] },
      ] },
  ],
};
export default scene;
