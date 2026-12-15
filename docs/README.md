# docs

Design, research and notes behind paros. No code here.

- `design/`: the design of the code on `main` that spans many modules or crates.
  `design/consensus-rules.md` holds the rules of matchmaking, reconfiguration, GC,
  retirement and the matchmaker set generations.
- `architecture/`: the target design of the journal service. It is being cut to what the
  code and the current goal need; its live parts move to `design/`.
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
- `dev-setup.md`: Nix, and the setup of Claude Code on the web.

When you add a paper, keep the `paper.pdf` and `transcript.md` pair. When you add an
analysis, cite the transcript and section it draws from.
