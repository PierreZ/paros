# website/site

The paros website. One Astro app, one style for every page. Build: `npm ci && npm run build` (output in `dist/`), preview:
`npm run dev`, tests: `npm run check-links` and `npm test` (see "Tests"). The live parts need the wasm first: `scripts/build-wasm.sh` stages
`paros-consensus` into `public/paxos/wasm/` and the live cell into `public/playground/wasm/`.

## What the site is for

The site shows what paros is today, in short pages: the Paxos flavors that it builds, a cell of
`parosd` to play with in the browser, the service, the code, and how each rule is checked. It
describes only what is in the repository on `main`: no plan, no old version, no date. No long
book pages and no "blabla": a page fits its job or goes. `scripts/check-words.mjs` fails on a
date, an issue number in parentheses, a plan or an old version in the text of any page
(`src/lib/now.mjs`), and `scripts/check-links.mjs` on a link to a tag or a commit.

| Path | Source | Job |
|---|---|---|
| `/` | `src/pages/index.astro` | what parosd is: a `parosctl` session of `docs/demo.md`, a live cell where a click kills a node (`public/home-cell.js`), what the cell does when it breaks, what is inside, and where to see each part (`src/where.ts`, `src/components/WhereToSee.astro`) |
| `/paxos/` | `src/pages/paxos/*.md`, `index.astro` | Learn: the course map (`src/course.ts`), the map of the flavors and the words; one page per flavor: the problem, a story and a step-through diagram, the rule, where in paros |
| `/paxos/concepts/` | `src/pages/paxos/concepts.astro` | one entry per verified card of `docs/knowledge/concepts/`, built from the card at build time: a new card needs its page in `SHOWN`, or the build fails |
| `/paxos/papers/` | `src/papers.ts`, `src/papers/`, `src/pages/paxos/papers/` + `public/paper.js` | the papers behind the flavors, as one course of five parts: one page per topic, in paper order, with prose and one or two scripted drawings (see "The paper walkthroughs") |
| `/playground/flow/` | `src/pages/playground/flow/` + `public/playground/flow*.js` | Journal playground: every role of one journal, one message at a time (see "The playground") |
| `/playground/` | `src/pages/playground/` + `public/playground/` | Cell playground: a live cell of five to nine nodes in the browser (see "The playground") |
| `/service/` | `src/pages/service/*` | The service: what a cell is, what a journal promises, how a cell runs itself, the failure contract, the timers, and the walk-through, each read from `docs/design/` and `docs/demo.md` |
| `/code/` | `src/pages/code/*` + `public/widgets.js` | The code: the crates by layer (`index.astro`), the consensus core and its flavors, the driver loop with the `Ready` widget, the deployments, the journal library, the examples |
| `/checks/` | `src/pages/checks/*` | The checks: the simulations, the fault levels, the oracles with their planted bugs, the judges, the walks of each flavor, the Quint models, the mutants, CI, and the paper departures, each read from the code |

The top bar (`src/nav.ts`) is `Learn · Journal playground · Cell playground · The service · The code · The checks`. The pages of
each section and their order are in `src/sections.ts`: the section map of each index and the pager
of each page read it, so a new page is added there once.

Old URLs (the Zola book, the mdbook `.html` pages, `/play/`, `/sandbox/`,
`/docs/`, `/consensus/*`, `/engineering/*` and `/parosd/*`) redirect in
`astro.config.mjs`. Add a redirect when a page moves. The page of a tool that the project
removed gets no redirect.

## Rules of the pages

These rules are Pierre's.

- **One question per page.** A page answers one question, and its title says it. A page is named
  for its question or its technique, never for an example or a crate.
- **Few words.** A reading page has at most 300 words of prose and no paragraph of more than
  three sentences (a paragraph, a list item or a quote). Tables, code, drawings and widgets do
  not count, nor a definition list (a table of terms), the links of a `<nav>`, or text that the
  page builds from a file of the repository and marks with `data-from="<path>"`. `npm run
  build` ends with `scripts/check-words.mjs`, which measures the `<main>` of every page
  (`src/lib/words.mjs`, with its tests), fails on a page over the budget, and fails when the
  text of a `data-from` element is not in its file (then it is prose); there is no list of
  pages that may pass it. What does not fit is in
  `docs/` or in the rustdoc: link to it, do not copy it. Do not move the text of an old page
  into a new page; write the page for its question.
- **One idea per drawing or animation.** A drawing shows an idea and does not claim to be a
  run. A run is a real run of `paros-consensus` (the story, the step-through, the widgets).
- **A limits box.** A page that shows what a part of paros does says what it does not do, in
  one box: `<aside class="callout" data-tag="What it does not do">`, with a short list. A paper page
  has none (see "The paper walkthroughs").
- **Facts from the code** (next section). No count, list or code sample is typed in a page.
- **The review proves each sentence** (`REVIEW.md`, "When the diff touches the website"): the
  reviewer lists each factual sentence of the diff and finds the file and line that prove it.

## Facts from the code

A page never holds a copy of code or of a figure that can go stale. `src/lib/source.mjs` reads
them from the repository at build time, and a reader throws when its marker is gone, so the
build fails:

- `excerpt(text, from, to, after)`: the lines between two markers of a file. In a Markdown page,
  a code block with `source="<path>" from="…" to="…"` (and `after="n"`) and no body is filled
  from the file (`src/lib/code-source.mjs`, a plugin of the Markdown processor):
  the driver loop of `code/driver.md` is the loop of the README of `paros-consensus`.
- `examples()`: the examples of the library crates and the programs (`crates/{lib,bin}/*/examples/*.rs`), each with the
  first sentence of its doc comment: the table of `/code/examples/`, and each example that a row
  of `/code/consensus/` names must exist.
- `journalRoles()`: the roles of a journal in `docs/demo.md`, the list of `/playground/`.
- `goals()`: the table of goals of `docs/design/goals.md`, "The goals", the list of `/service/`.
- `crates()`: the crates of the table of layers of `scripts/layers.sh`, with the `description`
  of each `Cargo.toml`: the table of `/code/`.
- `coreLayers()`: the modules of `paros-consensus` in each layer of
  `scripts/check-core-layers.sh`: the drawing of the layers on `/code/consensus/`.
- `simFlavors()`: the flavors of the walks of `consensus-sim` (`for_each_flavor!`).
- `oracles()`, `oracleControls()`, `walkChecks()`, `plantedBugs()`: the oracles of
  `consensus-sim`, the planted bugs that `tests/mutants.rs` expects each check to catch, and the
  checks of the walks that are not oracles (`/checks/claims/`).
- `simulations()`, `judgesOf()`, `faultLevels()`, `quintModels()`, `ciWorkflows()`,
  `departures()`: the five simulations and their judges, the fault levels of `journal-sim`, the
  Quint models, the CI workflows and their jobs, the paper departures (the pages of `/checks/`).
- `sectionOf()`, `tablesIn()`, `pointsOf()`, `tableAfter()`, `readingOrder()`, `journalCalls()`,
  `demoSteps()`: a section, its tables, its bold points or its numbered list of a Markdown file
  of the repository (the pages of `/service/` and `/code/journal/`).
- `demoSession()`, `demoBreak()`: the first session of `docs/demo.md`, each command with what it
  prints, and the command that breaks the cell in a step (the home page).
- `lineWith(text, needle)`, `repoFile(path)`, `spelled(n)` (a count in words).

### Each item of a list of the code has its entry

A page that lists a thing of the code holds an entry for each item, and the build fails when
an item has no entry or when an entry names an item that is gone (`same` in
`src/lib/lists.mjs`, with its tests). There is no list of items that may pass.

| List of the code | Its entries | Checked by |
|---|---|---|
| crates of `scripts/layers.sh` | `PAGE_OF` of `src/pages/code/index.astro` | the page, at build |
| role and deployment modules of `paros-consensus` | `modules` of each row of `FLAVORS` in `src/pages/code/consensus.astro` | the page, at build |
| flavors of `for_each_flavor!` of `consensus-sim` | the column "Walks" of `src/pages/checks/walks.md` (each name of "Trace view" is a `Spec::name` of `crates/sim/consensus-sim/src/cluster/trace.rs`, or `decree` or `batcher`) | `scripts/check-lists.mjs`, after the build |

The check proves that each item has an entry, not that the entry is right: the row of a walk and
its trace spec are for the review.

`.github/workflows/pages.yml` builds the site on a pull request that changes a file that the
build reads. `repoFile()` logs each one, and `scripts/check-reads.mjs`, at the end of `npm run
build`, fails when the filter of `pages.yml` does not match one of them: a new reader that reads
a new file adds its path to that filter.

`src/lib/source.test.mjs` checks each reader against the real files (`npm run test-unit`, which
`npm run build` runs first). A new fact on a page gets its reader here, with its test.

## One style

- Every page uses `src/layouts/Base.astro` (top bar, footer) and, for reading pages,
  `src/layouts/Doc.astro` (title block, prose, pager).
- Colours, fonts and components come from `website/shared/` (`tokens.css` is the only file
  with a colour; `base.css` has the top bar, labels, status chips, buttons, callouts,
  key-value tables, panels and strips). `scripts/sync-shared.mjs` copies it to
  `public/shared/` at build. `src/styles/site.css` holds the layout and prose only.
- Visual reference: a flat HUD ("teardown" bee, less 3D, more minimal): numbered panels
  (`src/components/Panel.astro`), a strip of key figures, status chips, mono labels, an
  amber accent for links, focus and the primary action only.
- One colour, one meaning: amber is the accent, the colour of the mark,
  green "passed" (`--pass`: a chosen value, a goal that holds, a right answer), blue a fault
  that something injected (`--fault`: a lost message), red a failed assertion or a dead process
  (`--fail`: two values chosen, a node that is down, a wrong answer), violet simulated time
  (`--time`, the clock of the playground). A state that is none of
  these (open, model only, refused, retired, a hole) is ink or muted. A message on the wire is
  ink (`--msg`) whatever its phase: its label names the phase. A mark never uses colour alone:
  it also has a glyph (✓ ✗ ✕ ●) or a label. Each text colour has 4.5:1 or more on the page and on
  a panel, and each meaning on its own tint. `src/lib/colours.test.mjs` checks the contrast and
  fails on a colour in a file of `src/`, `public/`, `scripts/` or `website/shared/` but
  `tokens.css` and the logo files (`public/favicon.svg`, `public/paros-logo.svg`,
  `website/shared/logo/`), which keep the colours of the mark.
- Flat: 1px rules, no soft shadow, no gradient, no radius. Box drawings for diagrams
  (`.arch`, `.seq` in `site.css`): single lines for a box, a double line for a cell.
- Every page works on a phone. Check each page you change at 390 px and 1280 px, light and
  dark, before a merge.

## Writing

ASD-STE100 Simplified Technical English. "cell", never "cluster"; "universe" above cells. Name
a symbol only if it exists in the code. Never name a person or an audience on the Paxos tools.

## The parts of a Paxos page

A Paxos page names its trace in its front matter (`trace: single-decree`) and puts
`<div data-steps>` where the diagram goes. `src/layouts/Doc.astro` inlines the recorded trace
(`src/traces/<name>.json`), so the page is complete before the wasm loads and without it. The
head comment of each script says what it draws, its keys and its addresses.

| Part | Script | Data |
|---|---|---|
| the step-through: each message of a run, then the same run live on the wasm | `public/steps.js` | `src/traces/` |
| the story: one screen per beat, with the questions | `public/story.js` | the runs with `beats` |
| the drawing that the story and the exercises share | `public/stage.js` | |
| the course: lessons, each a group of runs with one goal | `public/course.js` | `src/course.ts` |
| the tour: one run per chapter, played in watch mode | `public/tour.js` | `src/tour.ts`, `src/tour/` |
| "Your turn": the exercises on the live core (`lab: true` in the front matter, `<div data-lab="id id">`) | `public/lab.js` | `labs` in `src/course.ts` |
| the widgets (`widget: true`, `<div data-widget="NAME">`) | `public/widgets.js` | |

Rules of these parts:

- **No protocol logic in JavaScript.** Every decision, count and quorum answer comes from
  `paros-consensus`, through a trace or the wasm (`crates/support/paros-wasm/AGENTS.md` says how
  to change a run or an exercise). Never edit a trace by hand.
- **Nothing plays before the reader presses Play**, and an address never says "play". With
  reduced motion a screen appears complete and there is no Play. A hidden page stops the player
  and its timers.
- **The progress lives in the reader's browser only** (`localStorage`): no account, no server, no
  score. Every page works the same when the storage is blocked.
- **Every run has its place.** The build fails when a run with beats is in no lesson and in no
  chapter, or in two (`check` in `src/course.ts` and `src/tour.ts`). A chapter plays one tour
  run, in course order, and opens with the problem that it solves.
- **A "Break the rule" run ends with a "find the bug" question.** Every flavor page has one.
- **Every lesson has exercises.** A demo ("Show me how") never counts as solved.
- **Every screen of the tour fits a 390 x 660 phone.** The smoke test measures each one.
- **No bench figures and no performance numbers on the site.** One exception: a page under
  `/paxos/papers/` may report a result of the paper's own evaluation, said as the paper's, with its
  section or figure.

## The playground

`/playground/` runs the libraries of `parosd` and `parosctl` on a simulated network, disk and
clock: the bundle `paros_cell` (`crates/support/paros-wasm/AGENTS.md`, "The live cell"). These
rules are Pierre's.

- **Each click prints its line**: the `parosctl` line that it runs, or a `# sim:` line for a
  fault. A block is a line with its values as fields. The page has no other way to act on the cell.
- **No rule of paros in the page.** `parosctl` parses and refuses a line. The engine says which
  fault is possible (`acts`), and the page has a button for these only. The health and the roles
  come from `parosctl status ... --json`, which the worker asks at fixed simulated times.
- **No fault with no click**, and no replay mode.
- **The page says that the world is simulated**, and shows no measure of paros.
- **The cell runs in a worker** (`worker.js`), one worker for each cell: a new cell ends the old
  worker. A hidden tab stops the clock. The bundle loads at "Start", not with the page.

| Concern | File of `public/playground/` |
|---|---|
| the clock, and what the picture asks | `worker.js` |
| what the page reads and writes, and the steps of the tour, with no DOM (`src/lib/playground.test.mjs`) | `cell.js` |
| the page: the blocks, the picture, the terminal | `main.js` |

The home page runs the same cell for one journal: `public/home-cell.js` imports `worker.js` and
`cell.js`, forms the cell with the first steps of `TOUR` at the first click, and has one button on
each node. A change of these two files runs `tests/home.spec.mjs` too.

A new command in `docs/demo.md` can become a block (`BLOCKS`) or a step of the tour (`TOUR`). A
test holds each command of the tour to `docs/demo.md` and the faults to the engine.

`/playground/flow/` runs the roles of `paros-consensus` for one journal: the class `Flow` of the
bundle `paros_paxos` (`crates/support/paros-wasm/src/paxos/flow.rs`). The engine says what each
role holds and what is in flight; the page only draws it and sends moves. A message lands, is
lost, or a role is cut only on a click, by a scene, or by the two boxes "by themselves", which deliver the
oldest message that reached its receiver and tick each role. A scene is one animation that plays
by itself and plays again with Replay (Pierre's rule for this page; the cell page has no replay):
its steps make the moves that a click would make, and it stops the two boxes. Stop keeps the
scene, so Replay stays. With reduced motion a message of a scene lands at once.

| Concern | File of `public/playground/` |
|---|---|
| the reading of the view and of the address, with no DOM (`src/lib/playground-flow.test.mjs`) | `flow-view.js` |
| the scenes and their checks | `flow-scenes.js` |
| the page: the picture, the clocks of the page, the card, the panels | `flow.js` |

## The paper walkthroughs

`/paxos/papers/<paper>/<topic>/` tells a paper like a presentation. The walkthroughs are one course
of five parts, in the order of `order` of their descriptors:

| `order` | `slug` | The part |
|---|---|---|
| 1 | `paxos` | single-decree Paxos, from several papers (`sources`) |
| 2 | `multi-paxos` | Multi-Paxos, from the same papers |
| 3 | `matchmaker` | Matchmaker Paxos |
| 4 | `compartmentalized` | Compartmentalized Paxos |
| 5 | `ctrl` | protocol-aware recovery (CTRL), `docs/references/papers/protocol-aware-recovery/` |

The pager goes through all parts in one line. The last page that the reader opened stays in the
browser only, and the index shows "Continue". `src/papers.ts` finds the files, so a new part or
topic changes no shared list, no layout and no test. An author adds only:

- `src/papers/<paper>.ts`: the descriptor (`Paper`): **every** section of the paper (a free label,
  unique in the part, as "PMS 2.2"), and the topics in order with the sections that each one tells.
  `part` of a topic is its chapter, for the consecutive topics that have it, and `core: true` puts the
  page on the short path (see "Slides mode"). `also` of a topic names sections of other papers
  that the page uses (`[{ source: "Flexible Paxos", sections: ["3"] }]`): shown, not in the coverage.
  With `also`, `sections` may be empty; a topic with neither fails the build.
- `src/papers/<paper>/<scene>.ts`: one drawing (`Scene`). The types in `src/papers.ts` are the
  contract of the format.
- `src/pages/paxos/papers/<paper>/<topic>.md`: the page. Its front matter has `layout`, `paper`,
  `topic`, `scenes` ("a b") and `description`; the title comes from the descriptor. A scene goes at
  `<div data-scene="a"><p class="aside">The animation needs JavaScript.</p></div>`.

A scene has one of three kinds:

| `kind` | It shows | Ops |
|---|---|---|
| `"stage"` (the default) | actors on a grid, and their messages | `msg` a message to one or more; `set` the text lines of an actor; `mark` a state of an actor or a group; `show` and `hide`; `slots` the log of an actor; `title` a new title of a group; `lit` a named quorum on or off; `meter` the load bar of an actor (`value: null` removes it). `dashed` on a `msg` is a second kind of path, and `paths` of the scene names both |
| `"chart"` | the figures of an evaluation: bars, or lines on axes | `show` and `hide` a bar, a line or a rule (hidden until its `show`); `point` a marker on a line. A `free` line is drawn in the order of its points, a rule is a limit, and `about` prints "≈" |
| `"timeline"` | operations that overlap or not, and the order of events | `show` and `hide` a span or a lane; `mark` a state of a span; `pin` and `unpin` a labelled time on a span; `link` and `unlink` an arrow, "x before y"; `close` the end of an open span (`to: null` or `open: true`) |

### Slides mode

The pages are short and read like slides (`src/layouts/Paper.astro`, `public/paper.js`):

- **Chapters.** A page shows its part (of the 5 of the course, `COURSE`), its chapter, its place in
  both, and one tick for each page of the chapter. The index folds each chapter.
- **The short path.** The `core` topics of all parts, in course order, for the main ideas only. The
  index marks them "★ short path" and can show them alone. A core page links the next one, also in
  the next part. In a part with a core topic, each other page says "optional reading".
- **The page changes only when the reader asks.** ← and →, a swipe, the bar at the bottom of a phone,
  and the pager. A player, a field and a box that scrolls sideways keep their keys and their swipe. In
  a player the arrow keys move one step; the last step of the last scene has the link "Next page".
- **The change of page** is a view transition of the browser (`src/components/PageTurn.astro`), with
  none under reduced motion.
- The place, the short path and the bar are data of the descriptor, each in a `<nav>`, so they are not
  in the word count of the page. Put nothing else there.

Rules:

- **Each page ends with the "In paros" box**, `<aside class="callout" data-tag="In paros">`, or with a
  section `## In paros`. It says in one or two sentences what paros does with the idea of the page, first where paros departs from the
  paper, and links the code or the design note. Each sentence is proved against the code. The build
  fails on a page without the box. A paper page explains the paper, not a part of paros, so it has no
  "What it does not do" box.
- **A scene is a drawing, not a run.** The player says so on each one. It shows what the paper
  says, with the message names of the paper. A real run is on the page of the flavor.
- **The whole paper.** The build fails when a section of the descriptor is in no topic, and when
  a topic has no page, a page no topic, or a scene no page or two (`check()`). It also fails on a
  field that the types of `src/papers.ts` do not have, and on a missing label, because no type check
  runs in the build. A new field goes in the types and in the lists of `src/lib/papers.mjs`.
- **A step has one idea**: a caption of at most 2 sentences and 40 words. In a step the messages
  fly together, then the other ops apply. A message to a hidden actor fails the build: show the
  actor in an earlier step.
- **Small.** At most 6 columns and 5 rows. Prefer 3 or 4 columns: with 6, a box is 7 characters
  wide on a phone. The stage is at most 660 px high at 390 px (the smoke test measures it).
- **Put actors that talk in adjacent rows.** A message that crosses a row goes through a lane
  between the columns, and many of them share one lane. Keep a message label under about 20
  characters, and a group title shorter than one column plus a half.
- **Two quorums that meet are two `lit` sets**: the actors in both get a double outline, "∩" and
  the glyph of each set. `quorum` marks one group only.
- **`hot` is the bottleneck.** It is ink with "!", not red: red is a failure.
- **Two marks are red.** `down` ✕ is a dead process, and `wrong` ✗ is a rule that the run breaks (two
  values chosen, a wrong answer). A run that only waits is not `wrong`.
- **A slot is `chosen`, then `executed`.** A replica that executed the slot shows it with "»".
  A damaged entry of a log on disk is `faulty`: "≠" and the colour of a fault.
- **A `server`** (SV) is one box that is proposer, acceptor and learner. A `log` has no tag: a name
  service, a master, an operator, a garbage collector, a row of rounds.
- **A mark can have the word of the scene** in the key: `marks: { chosen: "fits" }`. Its colour keeps
  its meaning.
- **Every value has its number in print.** A chart also has a table of every value. Name the
  section or the figure of the paper on the page.
- **No protocol logic in `public/paper.js`.** The drawing of each step is made at build time
  (`frames` in `src/lib/papers.mjs`); the script only shows it.
- The page keeps the word budget of every reading page. The captions are not prose.
- **Link the other topics.** A few words of the prose are the link. A link with no place in the prose goes in
  one last line, `<nav class="see-also aside" aria-label="Related pages">See also: …</nav>`, with the titles of the pages.
- A new op or kind gets its place in `tests/paper-scenes.mjs`: scenes for the tests only, which
  the unit tests fold and the smoke test puts in a page.

## Tests

`.github/workflows/pages.yml` runs both on each pull request that touches the site,
`paros-wasm`, `paros-consensus`, the knowledge base cards (the Concepts
page is built from them) or the Cargo files, and before each deploy.
Both run on the built site, so build the wasm and the site first.

- **Link check**, `npm run check-links` (`scripts/check-links.mjs`, in `nix develop`): every
  `href` and `src` of `dist/`. A link inside the site names a file of `dist/`, and its
  `#anchor` names an `id` of that page (`#run=…` and `#lab=…` are addresses that a script
  reads). A link to this repository on GitHub (`blob/<ref>/…`, `tree/<ref>/…`) names a file
  or folder that exists at that ref (the working tree for `main`, `git ls-tree` for a tag),
  and its anchor on a Markdown file names a heading there, as GitHub writes the anchor
  (`§J4.2 The journal's sans-IO contract` is `#j42-the-journals-sans-io-contract`). Links to
  other sites are not fetched. A broken link is fixed; there is no list of links to skip.
- **Browser smoke test**, `npm test` (`tests/*.spec.mjs`, Playwright, Chromium only, in
  `nix develop .#site`: the flake gives the browser of nixpkgs's `playwright-driver`, and
  `@playwright/test` in `package.json` has its exact version; bump both together).
  `scripts/serve.mjs` serves `dist/` at `/paros/`. The test fails on a console error or
  warning, an uncaught exception, a failed request or an answer of 400 or more on any page,
  and on a page wider than 390 px at 390 px. On each page with a trace, the step-through
  must switch to the live wasm run (the chip says "live"), every story must reach its last
  screen, and every "What if" run its last step. One exercise of each lesson is solved by
  clicks on Deliver and Drop (the rows carry `data-kind`, `data-from` and `data-to`, from
  `WireMessage` in `paros-wasm`), and the page must say the goal holds. Two walks
  read the tour page's own data (`#tour`), so a new chapter, or a new guide on a page that a
  chapter links (`deeper`), is in them with no change of the test: every chapter of the tour
  plays each of its runs in order to its end with motion at speed 8, and every
  exercise with a guide plays "Show me how" to its end, with every line of its goal marked, and
  is not solved. Each page of a paper walkthrough plays every
  scene to its last step at 390 px, and so do the scenes of `tests/paper-scenes.mjs`, which use
  every op. The arrow keys, a swipe, the bar of a phone, the short path and the word count of the pages have
  their tests too. With `SMOKE_PORT=<port>`, two checkouts can run the test at the same time. The quorum picker,
  the `quorums` widget and the `Ready` widget must answer. The tour of the playground goes to its end at 1280 px and at 390 px.
  `tests/home.spec.mjs` kills a node of the home page, waits until the cell is healthy, and starts the node again. A new live part gets its test in
  the same pull request. No test is skipped, and a red run is not run again (`AGENTS.md`).
