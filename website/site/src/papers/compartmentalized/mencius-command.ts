// Figure 22 of the paper (f = 1), then the example of the skip message. The
// player has no kind for a server that has three roles: each one is drawn as a
// leader. The meter counts the messages of s1 for x, from the arrows of
// the figure. With three servers, s1 owns the entries 0, 3, … 99 and s3 owns
// 2, 5, … 98.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "One command of Mencius, then a slow server",
  grid: [3, 3],
  actors: [
    { id: "c1", kind: "client", label: "c1", at: [1, 2] },
    { id: "s1", kind: "leader", label: "s1", at: [1, 0] },
    { id: "s2", kind: "leader", label: "s2", at: [0, 1] },
    { id: "s3", kind: "leader", label: "s3", at: [2, 1] },
  ],
  groups: [{ id: "servers", title: "2f + 1 servers", members: ["s1", "s2", "s3"] }],
  steps: [
    { say: "Three servers tolerate one fault. Each server is a leader, an acceptor and a replica." },
    { say: "The client sends `x` to any server. Here it is `s1`.",
      do: [
        { op: "msg", from: "c1", to: "s1", label: "x" },
        { op: "meter", id: "s1", value: 1 / 8, label: "x: 1 msg" },
      ] },
    { say: "Server `s1` leads `x`. It gives `x` a log entry `i` that it owns, and sends Phase 2a.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "Phase2a⟨i, x⟩" },
        { op: "set", id: "s1", lines: ["i: x"] },
        { op: "meter", id: "s1", value: 3 / 8, label: "x: 3 msgs" },
      ] },
    { say: "The other servers are acceptors. They answer with Phase 2b.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "Phase2b⟨i, x⟩" },
        { op: "msg", from: "s3", to: "s1", label: "Phase2b⟨i, x⟩" },
        { op: "mark", id: "s2", state: "voted" },
        { op: "mark", id: "s3", state: "voted" },
        { op: "meter", id: "s1", value: 5 / 8, label: "x: 5 msgs" },
      ] },
    { say: "Server `s1` has a majority, so `x` is chosen. It tells the other servers.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "chosen⟨i, x⟩" },
        { op: "mark", id: "s1", state: "chosen" },
        { op: "meter", id: "s1", value: 7 / 8, label: "x: 7 msgs" },
      ] },
    { say: "Server `s1` executes `x` and sends the result to the client. It handled 8 messages for one command.",
      do: [
        { op: "msg", from: "s1", to: "c1", label: "result of x" },
        { op: "meter", id: "s1", value: 1, label: "x: 8 msgs" },
      ] },
    { say: "Now a slow server (our example). The next free log entry of `s3` is entry 11, and a Phase 2a for entry 99 arrives.",
      do: [
        { op: "mark", id: "s1", state: "idle" },
        { op: "mark", id: "s2", state: "idle" },
        { op: "mark", id: "s3", state: "idle" },
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "Phase2a⟨99, y⟩" },
        { op: "set", id: "s1", lines: ["99: y"] },
        { op: "set", id: "s3", lines: ["next: 11", "behind"] },
      ] },
    { say: "Server `s3` votes, and broadcasts a skip message with its vote. Server `s2` is not behind: it only votes.",
      do: [
        { op: "msg", from: "s3", to: "s1", label: "Phase2b⟨99, y⟩ + skip" },
        { op: "msg", from: "s3", to: "s2", label: "skip" },
        { op: "msg", from: "s2", to: "s1", label: "Phase2b⟨99, y⟩" },
        { op: "mark", id: "s2", state: "voted" },
        { op: "mark", id: "s3", state: "voted" },
      ] },
    { say: "Server `s3` owns the entries 11, 14 and so on, up to 98. The other servers put a noop in each of them.",
      do: [
        { op: "set", id: "s1", lines: ["99: y", "s3's entries:", "noop"] },
        { op: "set", id: "s2", lines: ["s3's entries:", "noop"] },
        { op: "set", id: "s3", lines: ["its entries:", "noop"] },
      ] },
  ],
};
export default scene;
