// Section 6, "Primary-Backup": Kafka with a protocol-aware recovery.
import type { Scene } from "../../papers";

const ok = (l: string) => ({ label: l, state: "chosen" as const });
const bad = (l: string) => ({ label: l, state: "faulty" as const });
const none = { label: "", state: "empty" as const };

const scene: Scene = {
  title: "A leader of Kafka repairs its messages",
  grid: [3, 2],
  marks: { chosen: "committed" },
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [1, 0] },
    { id: "s2", kind: "server", label: "S2", at: [0, 1] },
    { id: "s3", kind: "server", label: "S3", at: [2, 1] },
  ],
  steps: [
    { say: "Our example for section 6: one topic `T`, N = 3 and `min.insync.replicas` = 2. The primary `S1` has messages 1, 2 and 3.",
      do: [
        { op: "set", id: "s1", lines: ["leader"] },
        { op: "slots", id: "s1", cells: [ok("1"), ok("2"), { label: "3" }] },
        { op: "slots", id: "s2", cells: [ok("1"), ok("2"), none] },
        { op: "slots", id: "s3", cells: [ok("1"), ok("2"), none] },
      ] },
    { say: "Messages 1 and 2 are committed: at least two replicas persisted them. Only `S1` has message 3." },
    { say: "Messages 2 and 3 become faulty at the leader, and message 1 at `S3`. The storage layer still knows their identifiers.",
      do: [
        { op: "slots", id: "s1", cells: [ok("1"), bad("2"), bad("3")] },
        { op: "slots", id: "s3", cells: [bad("1"), ok("2"), none] },
      ] },
    { say: "The leader queries the followers with the identifier `⟨topic_id, message_id⟩`.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "⟨T, 2⟩?" }] },
    { say: "One correct answer is sufficient to fix a committed message.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "message 2" },
        { op: "slots", id: "s1", cells: [ok("1"), ok("2"), bad("3")] },
      ] },
    { say: "Then the leader asks for message 3.",
      do: [{ op: "msg", from: "s1", to: ["s2", "s3"], label: "⟨T, 3⟩?" }] },
    { say: "Both followers do not have it. The limit of the paper is N − `min.insync.replicas` = 1 such answer, so the leader discards message 3.",
      do: [
        { op: "msg", from: "s2", to: "s1", label: "do not have it" },
        { op: "msg", from: "s3", to: "s1", label: "do not have it" },
        { op: "slots", id: "s1", cells: [ok("1"), ok("2"), none] },
      ] },
    { say: "The log of the leader is correct. Now the follower `S3` queries the leader for its faulty message 1.",
      do: [{ op: "msg", from: "s3", to: "s1", label: "⟨T, 1⟩?" }] },
    { say: "The leader has all committed messages, so its answer is always the right one.",
      do: [
        { op: "msg", from: "s1", to: "s3", label: "message 1" },
        { op: "slots", id: "s3", cells: [ok("1"), ok("2"), none] },
      ] },
  ],
};
export default scene;
