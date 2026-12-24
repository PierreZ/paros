// Table 5 (b) of the paper: 5,000 cases for each system.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Table 5 (b): corruptions with lagging nodes",
  unit: "cases",
  max: 5000,
  bars: [
    { id: "lu", label: "LogCabin: unavailable", value: 4194 },
    { id: "ls", label: "LogCabin: unsafe", value: 141 },
    { id: "lc", label: "LogCabin: correct", value: 665 },
    { id: "zu", label: "ZooKeeper: unavailable", value: 1306 },
    { id: "zs", label: "ZooKeeper: unsafe", value: 1806 },
    { id: "zc", label: "ZooKeeper: correct", value: 1888 },
    { id: "c", label: "CTRL, each system: correct", value: 5000 },
  ],
  steps: [
    { say: "Table 5 (b), original LogCabin. It is unavailable in most of the 5,000 cases, and correct in 665.",
      do: [{ op: "show", id: ["lu", "ls", "lc"] }] },
    { say: "Original ZooKeeper is available more often, but it is unsafe in 1,806 cases.",
      do: [{ op: "show", id: ["zu", "zs", "zc"] }] },
    { say: "The CTRL version of each system recovers correctly in all 5,000 cases.",
      do: [{ op: "show", id: "c" }] },
  ],
};
export default scene;
