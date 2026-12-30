// The paros site (#810 (website redo 1/4)): one Astro app, one style.
// Every page uses src/layouts/Base.astro and the shared design system in
// website/shared/ (copied to public/shared/ by scripts/sync-shared.mjs).
import { defineConfig } from "astro/config";
import { satteri } from "@astrojs/markdown-satteri";
import { repoSource } from "./src/lib/code-source.mjs";

// Old URLs of the Zola site and of the mdbook before it. Each one points at
// the page that now holds its subject.
const single = ["choose-one-value", "safety"];
const multi = ["replicated-log", "stable-leader", "restart-safety", "truncation-and-snapshots", "linearizable-reads"];
const tricky = {
  "matchmaker-paxos": "matchmaker",
  "matchmaker-generations": "matchmaker",
  "matchmaking-before-phase-1": "matchmaker",
  "reconfiguration-is-a-round-change": "matchmaker",
  "quorum-systems": "quorums",
  "quorum-reads": "quorums",
  "persist-before-send": "multi-paxos",
  "phase-1-over-a-log": "multi-paxos",
  "recovery-and-gap-fill": "multi-paxos",
  "accepted-chosen-applied": "multi-paxos",
  "ballot-is-not-leadership": "multi-paxos",
  "trim-point-jump": "multi-paxos",
  "gc-and-watermarks": "matchmaker",
  "allocator-frontier": "multi-paxos",
  "faulty-records": "multi-paxos",
};
// The old pages of the service: each one goes to the service section.
const parosd = {
  "admin-views": "", bench: "", "journal-api": "", metrics: "", tls: "",
  cells: "", roles: "", tokens: "",
  layers: "", control: "", machines: "", "names-and-tokens": "", universe: "",
};

const redirects = {
  "/play": "/paxos/",
  "/play.html": "/paxos/",
  "/sandbox": "/playground/",
  "/sandbox/app": "/playground/",
  "/docs": "/service/",
  "/docs/quickstart": "/service/",
  "/docs/reference": "/service/",
  "/docs/playground": "/playground/",
  "/engineering": "/checks/",
  "/engineering/same-code": "/checks/",
  "/engineering/swarm": "/checks/",
  "/engineering/durable-writes": "/checks/",
  "/engineering/fsync": "/checks/",
  "/engineering/dogfooding": "/checks/",
  "/engineering/sans-io": "/code/driver/",
  "/engineering/simulation": "/checks/simulation/",
  "/engineering/mutants": "/checks/mutants/",
  "/engineering/grid-quorums": "/paxos/quorums/",
  "/consensus": "/code/",
  "/consensus/driver": "/code/driver/",
  "/consensus/deployments": "/code/deployments/",
  "/consensus/proof": "/checks/walks/",
  "/parosd": "/service/",
  "/paxos/play": "/paxos/",
  "/paxos/tricky": "/paxos/",
  "/paxos/beyond-multi-paxos": "/paxos/",
  "/beyond-multi-paxos.html": "/paxos/",
  "/journal": "/",
};
for (const p of ["calls", "segments", "matchmakers", "quorums-and-failures", "controller", "live", "checks"]) {
  redirects[`/journal/${p}`] = "/";
}
for (const p of single) {
  redirects[`/paxos/${p}`] = "/paxos/single-decree/";
  redirects[`/${p}.html`] = "/paxos/single-decree/";
}
for (const p of multi) {
  redirects[`/paxos/${p}`] = "/paxos/multi-paxos/";
  redirects[`/${p}.html`] = "/paxos/multi-paxos/";
}
for (const [p, to] of Object.entries(tricky)) redirects[`/paxos/tricky/${p}`] = `/paxos/${to}/`;
for (const [p, to] of Object.entries(parosd)) redirects[`/parosd/${p}`] = `/service/${to}`;

// Astro does not put the base in front of a redirect's target.
const BASE = "/paros";
for (const from of Object.keys(redirects)) redirects[from] = BASE + redirects[from];

export default defineConfig({
  site: "https://pierrez.github.io",
  base: BASE,
  trailingSlash: "always",
  redirects,
  markdown: {
    // A code block with `source="…"` is read from the repository (src/lib/code-source.mjs).
    processor: satteri({ mdastPlugins: [repoSource] }),
    shikiConfig: { theme: "css-variables" },
  },
});
