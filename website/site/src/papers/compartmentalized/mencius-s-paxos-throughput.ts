// Sections 8.1, 8.2 and 8.3: the peaks of the text without batches.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Before and after, without batches",
  kind: "chart",
  unit: "commands/s",
  max: 250000,
  bars: [
    { id: "mp", label: "MultiPaxos", value: 25000 },
    { id: "mp2", label: "Compartmentalized MultiPaxos", value: 150000, note: "6×" },
    { id: "me", label: "Mencius", value: 30000 },
    { id: "me2", label: "Compartmentalized Mencius", value: 250000, note: "8.3×" },
    { id: "sp", label: "S-Paxos", value: 22000 },
    { id: "sp2", label: "Compartmentalized S-Paxos", value: 180000, note: "8.2×" },
  ],
  steps: [
    { say: "The reference is MultiPaxos. With writes only and `f = 1`, the paper measures about 25,000 commands per second before and 150,000 after (section 8.1).",
      do: [{ op: "show", id: ["mp", "mp2"] }] },
    { say: "Mencius has many leaders. The paper measures about 30,000 (section 8.2), almost the same as MultiPaxos.",
      do: [{ op: "show", id: "me" }] },
    { say: "The paper applies compartmentalization to Mencius. It measures about 250,000: 8.3 times as much (section 8.2).",
      do: [{ op: "show", id: "me2" }] },
    { say: "S-Paxos keeps the commands away from the leader. The paper measures 22,000 (section 8.3).",
      do: [{ op: "show", id: "sp" }] },
    { say: "The paper applies compartmentalization to S-Paxos. It measures 180,000: 8.2 times as much (section 8.3).",
      do: [{ op: "show", id: "sp2" }] },
  ],
};
export default scene;
