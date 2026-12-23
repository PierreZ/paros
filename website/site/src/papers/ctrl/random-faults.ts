// Table 5 (a) of the paper: 5,000 cases for each system and each kind of fault.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Table 5 (a): random block faults",
  unit: "cases",
  max: 5000,
  bars: [
    { id: "lu", label: "LogCabin, corruption: unavailable", value: 738 },
    { id: "ls", label: "LogCabin, corruption: unsafe", value: 793 },
    { id: "zu", label: "ZooKeeper, corruption: unavailable", value: 807 },
    { id: "zs", label: "ZooKeeper, corruption: unsafe", value: 656 },
    { id: "le", label: "LogCabin, error: unavailable", value: 2497 },
    { id: "ze", label: "ZooKeeper, error: unavailable", value: 2469 },
    { id: "c", label: "CTRL, each of the four tests: correct", value: 5000 },
  ],
  steps: [
    { say: "Table 5 (a), original LogCabin. It is unavailable or unsafe in about 30% of the 5,000 cases with a corrupted block.",
      do: [{ op: "show", id: ["lu", "ls"] }] },
    { say: "Original ZooKeeper is also incorrect in about 30% of its cases.",
      do: [{ op: "show", id: ["zu", "zs"] }] },
    { say: "When the block returns an error, both original systems crash the node. No case is unsafe, but about 50% are unavailable.",
      do: [{ op: "show", id: ["le", "ze"] }] },
    { say: "CTRL recovers correctly in all 5,000 cases of each of the four tests.",
      do: [{ op: "show", id: "c" }] },
  ],
};
export default scene;
