// Section 3.3.4 and Figure 3: the typical log format, and the one of CLSTORE.
import type { Cell, Op, Scene } from "../../papers";

const row = (id: string, names: string[], bad: string[] = []): Op => ({
  op: "slots", id, cells: names.map((n): Cell => (bad.includes(n) ? { label: n, state: "faulty" } : { label: n })),
});
const typical = (...bad: string[]) => row("a", ["e1", "e2", "…"], bad);
const clstore = (...bad: string[]) => row("b", ["id1", "id2", "…", "e1", "e2", "…"], bad);

const scene: Scene = {
  title: "The identifier stands apart from the entry",
  grid: [1, 3],
  actors: [
    { id: "a", kind: "log", label: "typical log", at: [0, 0] },
    { id: "b", kind: "log", label: "CLSTORE log", at: [0, 1], hidden: true },
    { id: "s1", kind: "server", label: "S1", at: [0, 2] },
  ],
  steps: [
    { say: "Figure 3 (a): in a typical log an entry is a checksum, a length and the data. Its index and its epoch are inside the data.",
      do: [typical(), { op: "set", id: "a", lines: ["entry: cksum, len, data", "write(e), fsync()"] }] },
    { say: "Entry `e1` is faulty. Its index and epoch are in the bad bytes, so `S1` cannot say which entry it lost.",
      do: [typical("e1"), { op: "set", id: "s1", lines: ["which entry?"] }] },
    { say: "Figure 3 (b): CLSTORE puts an identifier for each entry at the head of the log. An append writes the entry, then its identifier, then does one `fsync`.",
      do: [
        typical(),
        { op: "show", id: "b" },
        clstore(),
        { op: "set", id: "b", lines: ["id: index, epoch, offset, cksum", "pwrite(e), pwrite(id), fsync()"] },
        { op: "set", id: "s1", lines: [] },
      ] },
    { say: "Entry `e1` is faulty again, and its identifier is still readable. `S1` can ask for the entry of this epoch and this index.",
      do: [clstore("e1"), { op: "msg", from: "b", to: "s1", label: "id1" }, { op: "set", id: "s1", lines: ["lost: ⟨epoch, index⟩ of e1"] }] },
    { say: "The offset in `id2` gives the place of `e2`. So `S1` reads the entries after the fault.",
      do: [{ op: "msg", from: "b", to: "s1", label: "id2: offset of e2" }, { op: "set", id: "s1", lines: ["lost: e1", "read: e2"] }] },
    { say: "A misdirected write strikes the disk. It can damage items that are near each other, but `id1` is far from `e1`.",
      do: [clstore("e1", "e2"), { op: "set", id: "s1", lines: ["lost: e1, e2", "id1, id2 readable"] }] },
    { say: "Both `e1` and `id1` are faulty, which is highly unlikely. CLSTORE crashes the node to preserve safety.",
      do: [clstore("id1", "e1"), { op: "set", id: "s1", lines: [] }, { op: "mark", id: "s1", state: "down" }] },
  ],
};
export default scene;
