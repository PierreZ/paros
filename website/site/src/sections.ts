// The pages of each section of the top bar, in reading order. The section
// map of each index (src/components/SectionMap.astro) and the pager of each
// reading page (src/layouts/Doc.astro) read this list, so a new page is
// added here once.
export interface Page { title: string; path: string; desc: string }

export const SECTIONS: Record<string, Page[]> = {
  "paxos/": [
    { title: "Single-decree Paxos", path: "paxos/single-decree/", desc: "Two phases choose one value, once." },
    { title: "Multi-Paxos", path: "paxos/multi-paxos/", desc: "A log of slots with a stable leader." },
    { title: "Matchmaker Paxos", path: "paxos/matchmaker/", desc: "Change the acceptors with no stop." },
    { title: "Compartmentalized Paxos", path: "paxos/compartmentalized/", desc: "Split the leader into roles that scale alone." },
    { title: "Quorums", path: "paxos/quorums/", desc: "Majority and grid: who must answer." },
    { title: "Concepts", path: "paxos/concepts/", desc: "One card for each idea that paros uses, mapped onto the code." },
    { title: "The papers", path: "paxos/papers/", desc: "The papers behind the flavors, one topic for each page." },
  ],
  "service/": [
    { title: "The service", path: "service/", desc: "One cell of machines that serves journals and heals itself." },
  ],
  "code/": [
    { title: "The code", path: "code/", desc: "The crates of paros, from the pure core to the programs." },
    { title: "The driver loop", path: "code/driver/", desc: "Input in, one Ready out: persist, then send, then learn." },
    { title: "The deployments", path: "code/deployments/", desc: "The three deployments and the matchmaker: what each runs." },
    { title: "How the core is checked", path: "code/proof/", desc: "Each flavor, with the walks that run it with faults on." },
  ],
  "checks/": [
    { title: "The checks", path: "checks/", desc: "How paros shows that each rule holds." },
    { title: "Simulation", path: "checks/simulation/", desc: "The same code, in a simulated world with faults." },
    { title: "Mutants and assertions", path: "checks/mutants/", desc: "A test must fail for each edit of the core." },
  ],
};

/** The pages of a section after its index. */
export function pagesOf(section: string): Page[] {
  return (SECTIONS[section] ?? []).filter((p) => p.path !== section);
}
