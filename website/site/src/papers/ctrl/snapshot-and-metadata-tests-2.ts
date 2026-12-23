// Table 6 (b) of the paper: 1,000 cases for each system.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "Table 6 (b): file-system metadata faults",
  unit: "cases",
  max: 1000,
  bars: [
    { id: "ls", label: "LogCabin, original: unsafe", value: 36 },
    { id: "lsc", label: "LogCabin, CTRL: unsafe", value: 0 },
    { id: "zs", label: "ZooKeeper, original: unsafe", value: 192 },
    { id: "zsc", label: "ZooKeeper, CTRL: unsafe", value: 0 },
    { id: "lu", label: "LogCabin, original: unavailable", value: 405 },
    { id: "luc", label: "LogCabin, CTRL: unavailable", value: 434 },
    { id: "zu", label: "ZooKeeper, original: unavailable", value: 329 },
    { id: "zuc", label: "ZooKeeper, CTRL: unavailable", value: 502 },
  ],
  steps: [
    { say: "Table 6 (b), 1,000 cases for each system. Original LogCabin does not always detect the fault, continues, and violates safety in 36 cases.",
      do: [{ op: "show", id: ["ls", "lsc"] }] },
    { say: "Original ZooKeeper violates safety in 192 cases, and the CTRL version in none.",
      do: [{ op: "show", id: ["zs", "zsc"] }] },
    { say: "CTRL always crashes the faulty node, so LogCabin with CTRL is unavailable in 434 cases, not 405. But it is correct in 566 cases, not 559.",
      do: [{ op: "show", id: ["lu", "luc"] }] },
    { say: "ZooKeeper with CTRL is unavailable in 502 cases, and the original in 329.",
      do: [{ op: "show", id: ["zu", "zuc"] }] },
  ],
};
export default scene;
