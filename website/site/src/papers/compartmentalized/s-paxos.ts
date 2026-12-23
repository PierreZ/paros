// Figure 25 of the paper (f = 1). The player has no kind for a server that has
// five roles: the leader is a leader, and the others are neutral boxes.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "S-Paxos: first the command, then its id",
  grid: [3, 3],
  actors: [
    { id: "s1", kind: "leader", label: "s1", at: [1, 0] },
    { id: "s2", kind: "log", label: "s2", at: [0, 1] },
    { id: "s3", kind: "log", label: "s3", at: [2, 1] },
    { id: "c2", kind: "client", label: "c2", at: [1, 2] },
  ],
  groups: [{ id: "servers", title: "2f + 1 servers", members: ["s1", "s2", "s3"] }],
  steps: [
    { say: "Each server has five roles, and `s1` is the leader. A label with `x` carries the command, and a label with only `id` does not." },
    { say: "The client sends `x` to any server. Here it is `s3`: it is the disseminator of `x`.",
      do: [
        { op: "msg", from: "c2", to: "s3", label: "x" },
        { op: "set", id: "s3", lines: ["x"] },
      ] },
    { say: "Server `s3` gives `x` a unique id, and broadcasts both.",
      do: [
        { op: "msg", from: "s3", to: ["s1", "s2"], label: "x, id" },
        { op: "set", id: "s3", lines: ["id → x"] },
      ] },
    { say: "Each server is a stabilizer: it keeps the pair in memory.",
      do: [
        { op: "set", id: "s1", lines: ["id → x"] },
        { op: "set", id: "s2", lines: ["id → x"] },
      ] },
    { say: "Servers `s1` and `s2` broadcast an acknowledgement to all servers. It has the id only.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "ack(id)" },
        { op: "msg", from: "s2", to: ["s1", "s3"], label: "ack(id)" },
      ] },
    { say: "The leader has acknowledgements from a majority: `x` is stable.",
      do: [{ op: "set", id: "s1", lines: ["id → x", "id stable"] }] },
    { say: "The leader runs MultiPaxos on the id.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "Phase2a⟨i, id⟩" },
        { op: "set", id: "s1", lines: ["id → x", "id stable", "log i: id"] },
      ] },
    { say: "The servers vote for the id, so the id is chosen.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "Phase2b⟨i, id⟩" },
        { op: "msg", from: "s3", to: "s1", label: "Phase2b⟨i, id⟩" },
        { op: "mark", id: "s2", state: "voted" },
        { op: "mark", id: "s3", state: "voted" },
        { op: "mark", id: "s1", state: "chosen" },
      ] },
    { say: "The leader tells the other servers that the id is chosen.",
      do: [
        { op: "msg", from: "s1", to: ["s2", "s3"], label: "chosen⟨i, id⟩" },
        { op: "set", id: "s2", lines: ["id → x", "log i: id"] },
        { op: "set", id: "s3", lines: ["id → x", "log i: id"] },
      ] },
    { say: "Server `s3` finds `x` in its memory, executes it and answers the client.",
      do: [
        { op: "msg", from: "s3", to: "c2", label: "result of x" },
        { op: "set", id: "s3", lines: ["id → x", "log i: id", "did x"] },
      ] },
  ],
};
export default scene;
