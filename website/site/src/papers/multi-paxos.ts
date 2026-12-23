// Part 2 of the course: Multi-Paxos, section 3 of "Paxos Made Simple"
// (docs/references/papers/paxos-made-simple/). The topics after
// change-the-servers add what that section leaves thin, from "Paxos Made
// Moderately Complex" and "Paxos Made Live"; the comment of each topic names its
// sources.
import type { Paper } from "../papers";

const paper: Paper = {
  slug: "multi-paxos",
  order: 2,
  title: "Paxos Made Simple: a log of values",
  authors: "Leslie Lamport",
  year: 2001,
  link: "https://lamport.azurewebsites.net/pubs/paxos-simple.pdf",
  sections: ["3"],
  topics: [
    { slug: "state-machine", core: true, part: "A log of commands", title: "How do many servers act as one?", sections: ["3"] },
    { slug: "one-instance-per-slot", core: true, part: "A log of commands", title: "How do the servers agree on one order?", sections: ["3"] },
    { slug: "the-leader", core: true, part: "A log of commands", title: "Who decides the place of a command?", sections: ["3"] },
    { slug: "phase-1-once", core: true, part: "One leader", title: "Why is one Phase 1 enough?", sections: ["3"] },
    { slug: "normal-case", core: true, part: "One leader", title: "What does one command cost?", sections: ["3"] },
    { slug: "gaps-and-noops", core: true, part: "One leader", title: "What does a new leader do with a gap?", sections: ["3"] },
    { slug: "ahead-of-the-log", part: "One leader", title: "Can the leader propose before the last command is chosen?", sections: ["3"] },
    { slug: "two-leaders", part: "One leader", title: "What if there are two leaders, or none?", sections: ["3"] },
    { slug: "change-the-servers", part: "One leader", title: "How can the set of servers change?", sections: ["3"] },
    { slug: "roles-in-practice", part: "In practice", title: "How do the roles look in a real design?", sections: [], also: [{ source: "Paxos Made Moderately Complex", sections: ["2", "4.3"] }] },
    { slug: "execute-in-order", core: true, part: "In practice", title: "When can a replica execute a command?", sections: [], also: [{ source: "Paxos Made Moderately Complex", sections: ["2"] }] },
    { slug: "clients-and-duplicates", part: "In practice", title: "What if a client sends a command two times?", sections: [], also: [{ source: "Paxos Made Moderately Complex", sections: ["1", "2", "3"] }, { source: "Paxos Made Live", sections: ["2", "5.3"] }] },
    { slug: "keep-a-leader", part: "In practice", title: "How does a cell keep one leader?", sections: [], also: [{ source: "Paxos Made Moderately Complex", sections: ["3"] }, { source: "Paxos Made Live", sections: ["4.2", "5.2"] }] },
    { slug: "leases-and-reads", part: "In practice", title: "How can a leader answer a read alone?", sections: [], also: [{ source: "Paxos Made Moderately Complex", sections: ["4.4"] }, { source: "Paxos Made Live", sections: ["5.2"] }] },
    { slug: "the-log-must-shrink", part: "In practice", title: "What can the acceptors forget?", sections: [], also: [{ source: "Paxos Made Moderately Complex", sections: ["4.1", "4.2"] }] },
    { slug: "snapshots", part: "In practice", title: "How does a late or damaged server come back?", sections: [], also: [{ source: "Paxos Made Live", sections: ["4.2", "5.1", "5.5"] }] },
    { slug: "words", part: "Before the next parts", title: "Which word is which?", sections: [], also: [{ source: "Paxos Made Moderately Complex", sections: ["2"] }] },
    { slug: "what-is-left", core: true, part: "Before the next parts", title: "What limits Multi-Paxos?", sections: [], also: [{ source: "Compartmentalized Paxos", sections: ["2.4", "3.1"] }] },
  ],
};
export default paper;
