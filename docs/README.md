# docs

Design, research and notes behind paros. No code here.

- `design/`: the design of the code on `main`, for what spans many modules or crates.
  - `goals.md`: the long-term goals of paros (the website reads its table).
  - `layers.md`: the layers of the crates and how CI holds them.
  - `cell.md`: the design of a parosd cell: its crates, the controller, tenants, copysets, limits.
  - `universe.md`: the levels above and below the cell, prepared for many cells: the directory, the namespaces, the lookup.
  - `consensus-overview.md`: how the roles of the core fit, and the matchmaker set handover.
  - `consensus-rules.md`: matchmaking, reconfiguration, GC, retirement, generations.
  - `failure-contract.md`: what a journal owes when a role stops answering: degraded, moved or healed.
  - `journal-calls.md`: the calls of `paros-journal` and what each one promises.
  - `journal-controller.md`: the rules and decisions of `paros-controller`.
  - `known-limits.md`: what the code does not do, as numbered entries.
  - `timers.md`: every timer of the product, its default, and what it counts.
  - `paper-departures.md`: each rule of the code that its paper does not give, with its check.

  The older, larger design of the service (cells, tenants, machines, coordinators, the frontend, the
  universe) is in [`docs/architecture/` at 7c5f3ab](https://github.com/PierreZ/paros/tree/7c5f3ab/docs/architecture).
- `knowledge/`: the Paxos knowledge base. One card per concept that paros uses, each backed
  by a paper or a real implementation and mapped onto the code. Start here for a protocol
  question: `knowledge/CLAUDE.md` is its map and `knowledge/concepts.md` its index.
- `references/papers/<name>/`: a source paper (`paper.pdf`) and its `transcript.md`. Read
  the transcript first: it is searchable and citable.
- `references/<repo>/`: notes on an external implementation (for example
  `references/frankenpaxos/` on Whittaker's code).
- `references/talks/<name>.md` and `references/articles/<name>.md`: a transcript of a talk or
  a digest of a blog post, headed by its source URL.
- `analysis/`: our own notes, drawn from the papers and other implementations.
- `demo.md`: a cell of five `parosd` on your machine (`nix run .#compose` with Docker, `nix run .#cell` without), command by command.
- `dev-setup.md`: Nix, and the setup of Claude Code on the web.

When you add a paper, keep the `paper.pdf` and `transcript.md` pair. When you add an
analysis, cite the transcript and section it draws from.
