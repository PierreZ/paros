// Section 8.5: the work of a write and of a read, with n = 3 and a capacity of
// 6 commands per second for each replica. The numbers are an example.
import type { Scene } from "../../papers";

const all = ["r1", "r2", "r3"];
const meters = (value: number, label: string) => all.map((id) => ({ op: "meter" as const, id, value, label }));

const scene: Scene = {
  title: "The work of a write and of a read",
  grid: [3, 2],
  actors: [
    { id: "c", kind: "client", label: "clients", at: [1, 0] },
    { id: "r1", kind: "replica", label: "r1", at: [0, 1] },
    { id: "r2", kind: "replica", label: "r2", at: [1, 1] },
    { id: "r3", kind: "replica", label: "r3", at: [2, 1] },
  ],
  steps: [
    { say: "There are `n = 3` replicas, and each one can process `α = 6` commands per second. These small numbers are our example.",
      do: meters(0, "0 of 6") },
    { say: "Every replica processes a write. The leader and the acceptors are not drawn.",
      do: [{ op: "msg", from: "c", to: all, label: "write" }, ...meters(1 / 6, "1 of 6")] },
    { say: "Only one replica processes a read.",
      do: [{ op: "msg", from: "c", to: "r2", label: "read" }, { op: "meter", id: "r2", value: 2 / 6, label: "2 of 6" }] },
    { say: "Reads only: each replica processes different reads. The three can do `T = 3 × 6 = 18` commands per second.",
      do: [...meters(1, "6 of 6"), ...all.map((id) => ({ op: "set" as const, id, lines: ["6 reads"] }))] },
    { say: "Writes only: the three replicas process the same 6 writes. So `T = 6`, and one more replica changes nothing.",
      do: all.map((id) => ({ op: "set" as const, id, lines: ["6 writes"] })) },
    { say: "One write for each three reads: the same 3 writes on every replica leave room for 3 reads on each one. So `T = 3 + 9 = 12`.",
      do: all.map((id) => ({ op: "set" as const, id, lines: ["3 writes", "3 reads"] })) },
    { say: "The formula agrees: `3 × 6 / (3 × 0.25 + 0.75) = 12`. With 75% reads, the result is less than 75% of 18.",
      do: [{ op: "set", id: "c", lines: ["T = 12"] }] },
  ],
};
export default scene;
