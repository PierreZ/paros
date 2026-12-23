// Paxos Made Simple, section 3, paragraph 10: a leader that proposes up to alpha
// commands ahead, here with alpha = 3. The paper loses 141 and chooses 142.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Three commands ahead, two of them lost",
  marks: { quorum: "majority" },
  grid: [3, 2],
  actors: [
    { id: "A", kind: "leader", label: "A", at: [1, 0] },
    { id: "B", kind: "learner", label: "B", at: [2, 0] }, 
    { id: "a1", kind: "acceptor", label: "a1", at: [0, 1] },
    { id: "a2", kind: "acceptor", label: "a2", at: [1, 1] },
    { id: "a3", kind: "acceptor", label: "a3", at: [2, 1] },
  ],
  steps: [
    { say: "Commands 1 to 140 are chosen and executed (»). With alpha = 3, leader `A` can propose 141, 142 and 143 now.",
      do: [
        { op: "set", id: "a1", lines: ["promised 1"] },
        { op: "set", id: "a2", lines: ["promised 1"] },
        { op: "set", id: "a3", lines: ["promised 1"] },
        { op: "set", id: "A", lines: ["number 1", "alpha = 3", "limit 143"] },
        { op: "slots", id: "A", cells: [{ label: "140 w", state: "executed" }, { label: "141", state: "empty" }, { label: "142", state: "empty" }, { label: "143", state: "empty" }, { label: "144", state: "empty" }] },
        { op: "slots", id: "B", cells: [{ label: "140 w", state: "executed" }, { label: "141", state: "empty" }, { label: "142", state: "empty" }, { label: "143", state: "empty" }, { label: "144", state: "empty" }] },
      ] },
    { say: "The leader proposes `x` in 141. All three requests are lost.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "accept 1, 141=x", lost: true },
        { op: "slots", id: "A", cells: [{ label: "140 w", state: "executed" }, { label: "141 x", state: "pending" }, { label: "142", state: "empty" }, { label: "143", state: "empty" }, { label: "144", state: "empty" }] },
      ] },
    { say: "The leader does not wait. It proposes `y` in 142, and these requests are lost too.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "accept 1, 142=y", lost: true },
        { op: "slots", id: "A", cells: [{ label: "140 w", state: "executed" }, { label: "141 x", state: "pending" }, { label: "142 y", state: "pending" }, { label: "143", state: "empty" }, { label: "144", state: "empty" }] },
      ] },
    { say: "The leader proposes `z` in 143, and these requests arrive.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "accept 1, 143=z" },
        { op: "set", id: "a1", lines: ["promised 1", "143=z (1)"] },
        { op: "set", id: "a2", lines: ["promised 1", "143=z (1)"] },
        { op: "set", id: "a3", lines: ["promised 1", "143=z (1)"] },
        { op: "slots", id: "A", cells: [{ label: "140 w", state: "executed" }, { label: "141 x", state: "pending" }, { label: "142 y", state: "pending" }, { label: "143 z", state: "pending" }, { label: "144", state: "empty" }] },
      ] },
    { say: "Acceptors `a1` and `a2` are a majority. Command `z` is chosen as command 143.",
      do: [
        { op: "msg", from: "a1", to: "A", label: "accepted 1, inst 143" },
        { op: "msg", from: "a2", to: "A", label: "accepted 1, inst 143" },
        { op: "mark", id: "a1", state: "quorum" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "slots", id: "A", cells: [{ label: "140 w", state: "executed" }, { label: "141 x", state: "pending" }, { label: "142 y", state: "pending" }, { label: "143 z", state: "chosen" }, { label: "144", state: "empty" }] },
      ] },
    { say: "Server `B` learns command 143. Its log has a hole in 141 and in 142.",
      do: [
        { op: "msg", from: "A", to: "B", label: "chosen 143=z" },
        { op: "mark", id: "a1", state: "idle" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "set", id: "B", lines: ["gap: 141, 142"] },
        { op: "slots", id: "B", cells: [{ label: "140 w", state: "executed" }, { label: "141", state: "hole" }, { label: "142", state: "hole" }, { label: "143 z", state: "chosen" }, { label: "144", state: "empty" }] },
      ] },
    { say: "The gap has two commands: alpha minus 1. No server can execute 143, and the leader cannot propose 144.",
      do: [
        { op: "set", id: "A", lines: ["number 1", "alpha = 3", "144: not yet"] },
      ] },
    { say: "No answer comes for 141 and 142. The leader sends the requests for 141 again first.",
      do: [
        { op: "msg", from: "A", to: ["a1", "a2", "a3"], label: "accept 1, 141=x" },
        { op: "set", id: "a1", lines: ["promised 1", "141=x (1)", "143=z (1)"] },
        { op: "set", id: "a2", lines: ["promised 1", "141=x (1)", "143=z (1)"] },
        { op: "set", id: "a3", lines: ["promised 1", "141=x (1)", "143=z (1)"] },
      ] },
    { say: "Acceptors `a2` and `a3` are a majority. Command `x` is chosen as command 141, and the leader executes it.",
      do: [
        { op: "msg", from: "a2", to: "A", label: "accepted 1, inst 141" },
        { op: "msg", from: "a3", to: "A", label: "accepted 1, inst 141" },
        { op: "mark", id: "a2", state: "quorum" },
        { op: "mark", id: "a3", state: "quorum" },
        { op: "slots", id: "A", cells: [{ label: "140 w", state: "executed" }, { label: "141 x", state: "executed" }, { label: "142 y", state: "pending" }, { label: "143 z", state: "chosen" }, { label: "144", state: "empty" }] },
      ] },
    { say: "Server `B` learns command 141 and executes it.",
      do: [
        { op: "msg", from: "A", to: "B", label: "chosen 141=x" },
        { op: "mark", id: "a2", state: "idle" },
        { op: "mark", id: "a3", state: "idle" },
        { op: "set", id: "B", lines: ["gap: 142"] },
        { op: "slots", id: "B", cells: [{ label: "140 w", state: "executed" }, { label: "141 x", state: "executed" }, { label: "142", state: "hole" }, { label: "143 z", state: "chosen" }, { label: "144", state: "empty" }] },
      ] },
    { say: "Commands 1 to 141 are chosen, so the leader can propose up to 141 + 3 = 144. Instance 142 is still open.",
      do: [
        { op: "set", id: "A", lines: ["number 1", "alpha = 3", "limit 144"] },
      ] },
    { say: "But leader `A` stops before it sends 142 again. No other server knows command `y`.",
      do: [
        { op: "mark", id: "A", state: "down" },
      ] },
    { say: "Server `B` has a gap in 142 and cannot execute 143. The next leader closes the gap with a no-op." },
  ],
};
export default scene;
