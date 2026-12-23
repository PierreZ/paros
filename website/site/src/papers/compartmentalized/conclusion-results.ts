// The two results of section 10 (also in the abstract and in section 1). The paper
// gives them as factors, so MultiPaxos is 1.
import type { Scene } from "../../papers";

const scene: Scene = {
  kind: "chart",
  title: "What the paper measures",
  unit: "× MultiPaxos",
  max: 16,
  bars: [
    { id: "mw", label: "MultiPaxos, writes only", value: 1 },
    { id: "cw", label: "Compartmentalized, writes only", value: 6 },
    { id: "mr", label: "MultiPaxos, 90% reads", value: 1 },
    { id: "cr", label: "Compartmentalized, 90% reads", value: 16 },
  ],
  steps: [
    { say: "These are measurements of the paper (section 10), not of paros. Each bar is a throughput, and MultiPaxos is 1.",
      do: [{ op: "show", id: "mw" }] },
    { say: "With writes only, Compartmentalized MultiPaxos has 6 times the throughput.",
      do: [{ op: "show", id: "cw" }] },
    { say: "MultiPaxos does not distinguish reads and writes (section 8.5). So it gains nothing from a load with 90% reads.",
      do: [{ op: "show", id: "mr" }] },
    { say: "With 90% reads, Compartmentalized MultiPaxos has 16 times the throughput. The reads skip the leader, and each one needs only one replica.",
      do: [{ op: "show", id: "cr" }] },
  ],
};
export default scene;
