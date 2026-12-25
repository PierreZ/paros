# Review rules

What a reviewer checks on a paros pull request, by the kind of diff. The doctrine is in
`AGENTS.md` and `crates/lib/paros-consensus/AGENTS.md`; this file only says where to look first. A reviewer is an agent or a person who did
not write the change.

Failure in paros means a broken Paxos guarantee: two values chosen for one slot, an
acknowledged write lost, a journal that cannot heal or advance after the faults stop, or a
judge that passes a broken run. Such a finding is always Important.

## How to report

- Give each finding its file and line, and the rule it breaks. A claim about behaviour with
  no file and line is not a finding.
- When a finding is one case of a pattern, say so and name the other cases, so that all of
  them get fixed.
- Skip what CI already checks: formatting, clippy, the layers, the module style, dead paths
  in Markdown, lockfiles and generated files.
- Style and naming are a Nit. Report five Nits at most: each one costs a commit and another
  round of review.
- A second review reads only what changed since the first one. After two rounds, list the
  Nits that are left in the PR description. An Important finding that is still open blocks the
  merge: take it to Pierre.

## On every pull request

- **The description matches the diff.** Each change is named, the small ones too. A file that
  the description does not explain is a finding.
- **The evidence is real.** The description says what was run and what it printed: the gates
  of `AGENTS.md` (*Build and test*), and, when a protocol rule changed, the simulation judge
  and its red control (`AGENTS.md`, "Follow the papers"). "Verified" with no run named is a
  finding.
- **The judge did not move.** Compare the judges on the branch with `main`. A pull request that
  changes behaviour and also loosens a judge of that behaviour is a finding, whatever its
  reason (`AGENTS.md`, the absolute rule: "No weaker check").
- **A new mechanism has a test that fails without it.** For a fix, the description names the
  test that was red first.
- **A comment states the invariant in the present tense.** A comment that the diff adds or
  changes says what is true now. A seed witness, a commit hash, a "decided on" date or the
  story of a fix in such a comment is a finding: it goes in the commit message. One issue
  number that names a design decision is allowed. Old comments in lines the diff does not
  touch are not a finding (the rule is applied file by file).

## When the diff touches a judge

These paths are judges. Read each change to them line by line.

| Path | Loosened means |
|---|---|
| an `assert!` in `crates/lib/paros-consensus/` | an assertion deleted or made weaker with no Paxos rule named in its place |
| `crates/sim/consensus-sim/src/harness.rs`, `cluster/trace/rules.rs` | a rule or a control deleted; a smaller search; a step that a view no longer keeps |
| `crates/lib/paros-consensus/src/models/` (the model checkers) | a property deleted; fewer seeds or a shorter schedule |
| `crates/lib/paros-consensus/models/` (the Quint models), `crates/sim/consensus-sim/tests/decree.rs` | a guard, a rule of an action or a part of `safe` removed or made wider; a value that a view no longer shows; a control step of the script deleted |
| `.github/workflows/`, `scripts/check.sh`, `scripts/check-*.sh`, `scripts/ci-plan.py`, `.claude/settings.json`, `.claude/hooks/` | a job or a step removed; a new `paths-ignore` or plan rule that skips a job when one of its inputs changed (`AGENTS.md`, "A job runs only when it can find something"); `continue-on-error`; a retry; a deny rule or a step of the Stop hook removed |
| `clippy.toml`, `[workspace.lints]`, a new `#[allow]` | a lint turned off |
| a test | `#[ignore]`, a deleted test, a retry loop, a longer timeout, a weaker assertion |

A stricter judge or a new one is not a finding.

## When the diff touches the website

The site states facts about the code, and a false sentence there is a bug
(`website/site/AGENTS.md`, "Rules of the pages").

- **Prove each sentence.** List each factual sentence that the diff adds or changes: a symbol,
  a count, a behaviour, a default, a test or a check that it names. For each one, give the file
  and the line that proves it. A sentence with no proof, or one that says more than the code
  does ("always", "full", "every"), is a finding.
- **A copy is a finding.** Code, a list or a count typed into a page, where a reader of
  `website/site/src/lib/source.mjs` can take it from the repository, is a finding.
- **The limits are said.** A page that shows what a part of paros does also says, in its
  limits box, what it does not do. A paper page (`/paxos/papers/`) has no limits box: it ends with
  the "In paros" box (`website/site/AGENTS.md`, "The paper walkthroughs"). Prove each sentence of that
  box against the code, and each sentence about the paper, the captions of the drawings too, against
  the PDF of the paper (page and section).

## When the diff touches a format

- `HardState`, `Message` or another type a driver persists or sends: the description says what an
  old reader does with it.
- A probe of `paros-consensus`: the text did not change (a slot is the hash of its message).

## When the diff touches a fence, a ballot or a quorum

- A comparison of ballots, a promise, a leader uuid fence, a generation fence, a retire leg or a
  quorum predicate: the description names the Paxos rule, and a unit test shows the bug with the
  rule off. A rule that the paper does not have needs a simulation judge with a red control, and
  its question in #1949 (questions for a model check) (`AGENTS.md`, "Follow the papers"). A
  rule that Compartmentalized Paxos does not give needs its entry in `docs/design/paper-departures.md`.
- Every quorum question goes through `membership/`. A count compared with a threshold in
  another place is a finding.
- The plain Multi-Paxos path sends and persists the same things as before.

## When the diff touches timing

- A new sleep, timeout or poll: it comes from a tunable with a documented floor, never a
  literal. A timeout that was raised to make a check pass is a finding.
