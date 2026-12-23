// Sections 8.1, 8.2 and 8.3: the peaks of the text with batches.
import type { Scene } from "../../papers";

const scene: Scene = {
  title: "Before and after, with batches",
  kind: "chart",
  unit: "commands/s",
  max: 850000,
  bars: [
    { id: "mp", label: "MultiPaxos", value: 200000 },
    { id: "mp2", label: "Compartmentalized MultiPaxos", value: 800000, note: "4×, our arithmetic" },
    { id: "me", label: "Mencius", value: 200000, note: "\"nearly\" 200,000; the plot shows about 168,000" },
    { id: "me2", label: "Compartmentalized Mencius", value: 850000, note: "4.25×" },
    { id: "sp", label: "S-Paxos", value: 180000 },
    { id: "sp2", label: "Compartmentalized S-Paxos", value: 750000, note: "4.16×" },
  ],
  steps: [
    { say: "The same test with batches. For MultiPaxos, the paper measures about 200,000 commands per second before and 800,000 after (section 8.1).",
      do: [{ op: "show", id: ["mp", "mp2"] }] },
    { say: "For Mencius with batches, the text of the paper gives nearly 200,000 (section 8.2). Its plot shows less: about 168,000 (read from Figure 30b).",
      do: [{ op: "show", id: "me" }] },
    { say: "For Compartmentalized Mencius with batches, it measures 850,000: 4.25 times as much (section 8.2).",
      do: [{ op: "show", id: "me2" }] },
    { say: "For S-Paxos with batches, the paper measures 180,000 (section 8.3).",
      do: [{ op: "show", id: "sp" }] },
    { say: "For Compartmentalized S-Paxos with batches, it measures 750,000: 4.16 times as much (section 8.3).",
      do: [{ op: "show", id: "sp2" }] },
  ],
};
export default scene;
