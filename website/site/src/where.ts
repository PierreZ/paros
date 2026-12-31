// Where to see each part of paros: for each part, the page of each section
// that shows it. The home page draws it (src/components/WhereToSee.astro),
// and the build fails when a page here is not a page of the site.
import { SECTIONS } from "./sections";

export interface Part { part: string; learn?: string; play?: string; service?: string; code?: string; checks?: string }

export const PARTS: Part[] = [
  { part: "A cell that heals itself", play: "playground/", service: "service/cell/", code: "code/", checks: "checks/faults/" },
  { part: "A machine that dies", play: "playground/", service: "service/failures/", checks: "checks/simulation/" },
  { part: "A journal", learn: "paxos/multi-paxos/", play: "playground/", service: "service/journal/", code: "code/journal/", checks: "checks/judges/" },
  { part: "Compartmentalized Paxos", learn: "paxos/compartmentalized/", play: "playground/flow/", code: "code/deployments/", checks: "checks/walks/" },
  { part: "Matchmaker Paxos", learn: "paxos/matchmaker/", play: "playground/flow/", code: "code/deployments/", checks: "checks/models/" },
  { part: "Multi-Paxos and the log", learn: "paxos/multi-paxos/", code: "code/driver/", checks: "checks/claims/" },
  { part: "Single-decree Paxos", learn: "paxos/single-decree/", code: "code/consensus/", checks: "checks/walks/" },
];

/** The pages that a part may name: every page of a section, and the two playgrounds. */
const KNOWN = new Set([...Object.values(SECTIONS).flat().map((p) => p.path), "playground/", "playground/flow/"]);
for (const p of PARTS) {
  for (const path of [p.learn, p.play, p.service, p.code, p.checks]) {
    if (path && !KNOWN.has(path)) throw new Error(`where.ts: ${p.part} names ${path}, which is no page of a section`);
  }
}
