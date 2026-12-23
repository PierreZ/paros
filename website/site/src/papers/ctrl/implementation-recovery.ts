// Section 4.2, "LogCabin": the recovery in the RPCs of Raft.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const log = [ok("1"), ok("2"), ok("3")];

const scene: Scene = {
  title: "LogCabin: one new RPC, one changed RPC",
  grid: [2, 3],
  marks: { chosen: "committed" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 0] },
    { id: "s2", kind: "server", label: "S2", at: [1, 1] },
    { id: "s3", kind: "server", label: "S3", at: [0, 2] },
  ],
  steps: [
    { say: "Our example of section 4.2. `S1` is the leader of term 2, and its entry 2 is faulty: `⟨term, index⟩` is `⟨1, 2⟩`.",
      do: [
        { op: "set", id: "s1", lines: ["leader, term 2"] },
        { op: "slots", id: "s1", cells: [ok("1"), bad("2"), ok("3")] },
        { op: "slots", id: "s2", cells: [ok("1"), ok("2"), bad("3")] },
        { op: "slots", id: "s3", cells: [bad("1"), ok("2"), ok("3")] },
      ] },
    { say: "The leader sends the new RPC. A partition loses all its messages.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "recover ⟨1, 2⟩?", lost: true }] },
    { say: "The leader does not start normal operation with a faulty entry. After the recovery timeout it steps down.",
      do: [{ op: "set", id: "s1", lines: ["steps down"] }] },
    { say: "Now another node can become the leader. `S2` leads term 3, and its entry 3 is faulty.",
      do: [
        { op: "set", id: "s1", lines: ["partitioned"] },
        { op: "set", id: "s2", lines: ["leader, term 3"] },
      ] },
    { say: "`S2` also uses the new RPC, and this time a follower gets it.",
      do: [{ op: "msg", from: "s2", to: "s3", label: "recover ⟨1, 3⟩?" }] },
    { say: "`S3` has a correct entry 3. The leader is fixed, and normal operation starts.",
      do: [
        { op: "msg", from: "s3", to: "s2", label: "⟨1, 3⟩, entry" },
        { op: "slots", id: "s2", cells: log },
      ] },
    { say: "The leader sends the usual `AppendEntries` RPC.",
      do: [{ op: "msg", from: "s2", to: "s3", label: "AppendEntries" }] },
    { say: "In its response, `S3` lists its faulty entries and chunks. It applies no command yet.",
      do: [{ op: "msg", from: "s3", to: "s2", label: "ok, faulty ⟨1, 1⟩" }] },
    { say: "A subsequent `AppendEntries` carries the correct entry. Now `S3` starts to apply commands to its state machine.",
      do: [
        { op: "msg", from: "s2", to: "s3", label: "AppendEntries + 1" },
        { op: "slots", id: "s3", cells: log },
        { op: "set", id: "s3", lines: ["applies"] },
      ] },
  ],
};
export default scene;
