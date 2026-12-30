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
    { title: "What is the paros service?", path: "service/", desc: "One cell of machines that serves journals and heals itself." },
    { title: "What does a journal promise?", path: "service/journal/", desc: "The calls of a journal, and the answers to a write." },
    { title: "How does a cell run itself?", path: "service/cell/", desc: "One control journal, one controller, and machines that read it." },
    { title: "What happens when a machine dies?", path: "service/failures/", desc: "The failure contract, role by role." },
    { title: "How long does a cell wait?", path: "service/timers/", desc: "Every timer, with its default and its kind." },
    { title: "How do you run a cell?", path: "service/run/", desc: "Five machines on one host, then break them." },
  ],
  "code/": [
    { title: "The code", path: "code/", desc: "The crates of paros, from the pure core to the programs." },
    { title: "The driver loop", path: "code/driver/", desc: "Input in, one Ready out: persist, then send, then learn." },
    { title: "The deployments", path: "code/deployments/", desc: "The three deployments and the matchmaker: what each runs." },
  ],
  "checks/": [
    { title: "How does paros show that it is right?", path: "checks/", desc: "The checks, in figures read from the code." },
    { title: "What runs in simulation?", path: "checks/simulation/", desc: "Five simulations of the code that ships, from the core to a cell." },
    { title: "Which faults does a run survive?", path: "checks/faults/", desc: "The fault levels, from calm to every family at once." },
    { title: "What does the core promise?", path: "checks/claims/", desc: "Each oracle of the core, with the planted bug that it must catch." },
    { title: "Who judges a run?", path: "checks/judges/", desc: "The judges of the journal, the state machine, the election and the cell." },
    { title: "Which walks run each flavor?", path: "checks/walks/", desc: "Each flavor of the core, with its walks and its trace view." },
    { title: "Does the code stay inside a model?", path: "checks/models/", desc: "Quint models that follow the walks step by step." },
    { title: "Would a test see a bug?", path: "checks/mutants/", desc: "Mutants of the core, and hard assertions in release." },
    { title: "What runs on each change?", path: "checks/ci/", desc: "The jobs of each pull request, and the nights." },
    { title: "Where does paros leave the papers?", path: "checks/departures/", desc: "Each rule that the papers do not give, with its check." },
  ],
};

/** The pages of a section after its index. */
export function pagesOf(section: string): Page[] {
  return (SECTIONS[section] ?? []).filter((p) => p.path !== section);
}
