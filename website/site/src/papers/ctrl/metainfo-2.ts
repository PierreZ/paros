// Sections 3.3.1 and 3.3.3 (its last paragraph): the two local copies, and the
// temporary file with its rename.
import type { Scene } from "../../papers";

const cell = (label: string, state?: "faulty" | "empty") => [{ label, ...(state && { state }) }];

const scene: Scene = {
  title: "Two copies, and a rename",
  grid: [2, 2],
  actors: [
    { id: "s1", kind: "server", label: "S1", at: [0, 1] },
    { id: "t", kind: "log", label: "temporary file", at: [1, 1] },
    { id: "a", kind: "log", label: "copy 1", at: [0, 0] },
    { id: "b", kind: "log", label: "copy 2", at: [1, 0] },
  ],
  steps: [
    { say: "Our drawing of section 3.3.1: `S1` keeps two copies of its metainfo on its own disk.",
      do: [
        { op: "slots", id: "t", cells: cell("", "empty") },
        { op: "slots", id: "a", cells: cell("epoch 2") },
        { op: "slots", id: "b", cells: cell("epoch 2") },
      ] },
    { say: "`S1` must write epoch 3. It writes to a temporary file, never over a copy.",
      do: [{ op: "msg", from: "s1", to: "t", label: "write" }, { op: "slots", id: "t", cells: cell("epo") }] },
    { say: "A crash before the rename leaves a part of the temporary file. The two copies are complete.",
      do: [{ op: "mark", id: "s1", state: "down" }, { op: "slots", id: "t", cells: cell("epo", "faulty") }] },
    { say: "After the restart `S1` discards the temporary file. A crash never leaves a corrupted copy.",
      do: [{ op: "mark", id: "s1", state: "idle" }, { op: "slots", id: "t", cells: cell("", "empty") }] },
    { say: "`S1` writes the temporary file again, now complete.",
      do: [{ op: "msg", from: "s1", to: "t", label: "write" }, { op: "slots", id: "t", cells: cell("epoch 3") }] },
    { say: "An atomic rename makes it the new copy 1. Copy 2 still has epoch 2.",
      do: [
        { op: "msg", from: "t", to: "a", label: "rename" },
        { op: "slots", id: "t", cells: cell("", "empty") },
        { op: "slots", id: "a", cells: cell("epoch 3") },
      ] },
    { say: "`S1` does the same for copy 2. First it writes the temporary file.",
      do: [{ op: "msg", from: "s1", to: "t", label: "write" }, { op: "slots", id: "t", cells: cell("epoch 3") }] },
    { say: "Then the rename makes it the new copy 2.",
      do: [
        { op: "msg", from: "t", to: "b", label: "rename" },
        { op: "slots", id: "t", cells: cell("", "empty") },
        { op: "slots", id: "b", cells: cell("epoch 3") },
      ] },
    { say: "Later the disk corrupts copy 1. No crash can do this, so `S1` knows that it is a storage corruption.",
      do: [{ op: "slots", id: "a", cells: cell("epoch 3", "faulty") }] },
    { say: "`S1` uses copy 2, and asks no other node.",
      do: [{ op: "msg", from: "b", to: "s1", label: "epoch 3" }] },
  ],
};
export default scene;
