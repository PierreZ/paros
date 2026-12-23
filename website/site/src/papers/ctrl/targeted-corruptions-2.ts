// Table 4 of the paper. LogCabin and ZooKeeper have the same numbers.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Table 4: the outcomes, the same for both systems",
  unit: "cases",
  max: 2401,
  bars: [
    { id: "t1", label: "Possible, truncate: unsafe", value: 2355 },
    { id: "t2", label: "Possible, truncate: correct", value: 46 },
    { id: "c1", label: "Possible, crash: unavailable", value: 2355 },
    { id: "c2", label: "Possible, crash: correct", value: 46 },
    { id: "p", label: "Possible, CTRL: correct", value: 2401 },
    { id: "nt", label: "Not possible, truncate: unsafe", value: 1695 },
    { id: "nc", label: "Not possible, crash: unavailable", value: 1695 },
    { id: "np", label: "Not possible, CTRL: unavailable", value: 1695 },
  ],
  steps: [
    { say: "Table 4, the 2,401 cases where a recovery is possible. When the original systems truncate, 2,355 cases are unsafe.",
      do: [{ op: "show", id: ["t1", "t2"] }] },
    { say: "When they crash the node, no case is unsafe, but the same 2,355 cases are unavailable.",
      do: [{ op: "show", id: ["c1", "c2"] }] },
    { say: "CTRL recovers correctly in all 2,401 cases.",
      do: [{ op: "show", id: "p" }] },
    { say: "In the other 1,695 cases, an entry has no intact copy. The original systems are unsafe or unavailable in all of them.",
      do: [{ op: "show", id: ["nt", "nc"] }] },
    { say: "CTRL stays unavailable by design, because to continue would violate safety.",
      do: [{ op: "show", id: "np" }] },
  ],
};
export default scene;
